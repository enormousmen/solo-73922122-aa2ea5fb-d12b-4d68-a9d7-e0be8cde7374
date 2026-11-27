"""Persistence + transactional reservation service.

Concurrency model
-----------------
All state-changing operations are serialized in this process with a
``threading.Lock`` **and** run inside a SQLite ``BEGIN IMMEDIATE``
transaction.  Inside that transaction the current free capacity is
re-read and the whole batch is planned against the effective committed
state, so concurrent reserve/release decisions always use the margin
valid at their effective instant.

``occupied_cores.core_pk`` is a primary key: even if the database were
accessed by another process, a physical core can never be double-booked.
Releasing deletes the matching rows, which makes the cores available
again; existing reservations are never moved.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .allocator import AllocationError, Assignment, ContainerSpec, NodeFree, plan_batch
from .topology import Topology


class NotFoundError(LookupError):
    pass


class ServiceBusyError(RuntimeError):
    pass


SCHEMA = """
CREATE TABLE IF NOT EXISTS nodes (
    node_id            INTEGER PRIMARY KEY,
    memory_total_mb    INTEGER NOT NULL CHECK (memory_total_mb > 0)
);

CREATE TABLE IF NOT EXISTS cores (
    core_pk             INTEGER PRIMARY KEY AUTOINCREMENT,
    node_id             INTEGER NOT NULL REFERENCES nodes(node_id),
    physical_core_id    INTEGER NOT NULL,
    logical_cpus        TEXT NOT NULL,
    UNIQUE (node_id, physical_core_id)
);

CREATE TABLE IF NOT EXISTS batches (
    batch_id    TEXT PRIMARY KEY,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS reservations (
    reservation_id  TEXT PRIMARY KEY,
    batch_id        TEXT NOT NULL REFERENCES batches(batch_id),
    container_name  TEXT,
    node_id         INTEGER NOT NULL REFERENCES nodes(node_id),
    cores           INTEGER NOT NULL CHECK (cores > 0),
    memory_mb       INTEGER NOT NULL CHECK (memory_mb > 0),
    status          TEXT NOT NULL DEFAULT 'active'
                    CHECK (status IN ('active', 'released')),
    created_at      TEXT NOT NULL,
    released_at     TEXT
);

CREATE INDEX IF NOT EXISTS idx_reservations_status ON reservations(status);
CREATE INDEX IF NOT EXISTS idx_reservations_batch  ON reservations(batch_id);

-- Immutable per-reservation record of the physical/logical CPUs handed out.
CREATE TABLE IF NOT EXISTS reservation_cores (
    reservation_id      TEXT NOT NULL REFERENCES reservations(reservation_id),
    core_pk             INTEGER NOT NULL,
    node_id             INTEGER NOT NULL,
    physical_core_id    INTEGER NOT NULL,
    logical_cpus        TEXT NOT NULL,
    PRIMARY KEY (reservation_id, core_pk)
);

-- The authoritative exclusivity table: one row per currently occupied core.
CREATE TABLE IF NOT EXISTS occupied_cores (
    core_pk         INTEGER PRIMARY KEY REFERENCES cores(core_pk),
    reservation_id  TEXT NOT NULL REFERENCES reservations(reservation_id)
);
CREATE INDEX IF NOT EXISTS idx_occupied_reservation
    ON occupied_cores(reservation_id);
"""


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


log = logging.getLogger("numa.service")


def format_cpuset(cpus: list[int]) -> str:
    """Compress sorted CPU ids into kernel cpuset syntax: 0-1,16-17."""
    if not cpus:
        return ""
    out: list[str] = []
    start = prev = cpus[0]
    for x in cpus[1:]:
        if x == prev + 1:
            prev = x
            continue
        out.append(str(start) if start == prev else f"{start}-{prev}")
        start = prev = x
    out.append(str(start) if start == prev else f"{start}-{prev}")
    return ",".join(out)


class ReservationService:
    def __init__(self, db_path: str | Path, topology: Topology):
        self.db_path = str(db_path)
        self.topology = topology
        # Serializes mutations (and their read-then-plan critical section).
        self._write_lock = threading.Lock()
        self._initialize()

    # ---------- plumbing ----------

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path, timeout=15.0, isolation_level=None, check_same_thread=False
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 15000")
        return conn

    def _initialize(self) -> None:
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        conn = self._connect()
        try:
            # WAL lets GET readers proceed while a writer is committing.
            conn.execute("PRAGMA journal_mode = WAL")
            conn.executescript(SCHEMA)
            for node in self.topology.nodes:
                conn.execute(
                    "INSERT OR IGNORE INTO nodes(node_id, memory_total_mb) VALUES (?, ?)",
                    (node.node_id, node.memory_total_mb),
                )
                for core in node.cores:
                    conn.execute(
                        """
                        INSERT INTO cores(node_id, physical_core_id, logical_cpus)
                        VALUES (?, ?, ?)
                        ON CONFLICT(node_id, physical_core_id) DO UPDATE SET
                            logical_cpus = excluded.logical_cpus
                        """,
                        (node.node_id, core.physical_core_id,
                         json.dumps(list(core.logical_cpus))),
                    )
        finally:
            conn.close()

    # ---------- snapshots / serialization ----------

    def _free_snapshot(self, conn: sqlite3.Connection) -> list[NodeFree]:
        rows = conn.execute(
            """
            SELECT n.node_id AS node_id,
                   n.memory_total_mb AS total_mb,
                   COALESCE((
                       SELECT SUM(r.memory_mb)
                       FROM reservations r
                       WHERE r.node_id = n.node_id AND r.status = 'active'
                   ), 0) AS used_mb
            FROM nodes n
            ORDER BY n.node_id
            """
        ).fetchall()

        core_rows = conn.execute(
            """
            SELECT c.core_pk AS core_pk, c.node_id AS node_id
            FROM cores c
            WHERE NOT EXISTS (
                SELECT 1 FROM occupied_cores o WHERE o.core_pk = c.core_pk
            )
            ORDER BY c.core_pk
            """
        ).fetchall()
        free_cores: dict[int, list[int]] = {r["node_id"]: [] for r in rows}
        for cr in core_rows:
            free_cores.setdefault(cr["node_id"], []).append(cr["core_pk"])

        return [
            NodeFree(
                node_id=r["node_id"],
                core_pks=free_cores.get(r["node_id"], []),
                free_memory_mb=r["total_mb"] - r["used_mb"],
            )
            for r in rows
        ]

    def _core_info(self, conn: sqlite3.Connection, core_pk: int) -> sqlite3.Row:
        row = conn.execute(
            "SELECT core_pk, node_id, physical_core_id, logical_cpus "
            "FROM cores WHERE core_pk = ?",
            (core_pk,),
        ).fetchone()
        if row is None:  # should never happen
            raise RuntimeError(f"core_pk {core_pk} missing from topology table")
        return row

    # ---------- commands ----------

    def create_batch(self, containers: list[dict[str, Any]]) -> dict[str, Any]:
        """Atomically reserve a whole batch or raise AllocationError."""
        specs = [
            ContainerSpec(
                index=i,
                cores=int(c["cores"]),
                memory_mb=int(c["memory_mb"]),
                node_id=c.get("node_id"),
                name=c.get("name") or f"container-{i + 1}",
            )
            for i, c in enumerate(containers)
        ]

        with self._write_lock:
            conn = self._connect()
            try:
                try:
                    conn.execute("BEGIN IMMEDIATE")
                except sqlite3.OperationalError as exc:
                    raise ServiceBusyError("database busy, retry") from exc

                # Re-read effective state inside the write transaction.
                snapshot = self._free_snapshot(conn)
                assignments = plan_batch(specs, snapshot)

                batch_id = new_id("batch")
                created_at = utc_now_iso()
                conn.execute(
                    "INSERT INTO batches(batch_id, created_at) VALUES (?, ?)",
                    (batch_id, created_at),
                )

                reserved: list[dict[str, Any]] = []
                for spec, asg in zip(specs, assignments):
                    rid = new_id("rsv")
                    cpus: list[int] = []
                    core_descriptors: list[dict[str, Any]] = []
                    core_info_rows = [self._core_info(conn, pk)
                                     for pk in asg.core_pks]
                    for info in core_info_rows:
                        logical = json.loads(info["logical_cpus"])
                        cpus.extend(logical)
                        core_descriptors.append({
                            "physical_core_id": info["physical_core_id"],
                            "logical_cpus": logical,
                        })

                    cpus = sorted(cpus)
                    # Parent row first (child tables carry FKs to reservations).
                    conn.execute(
                        """
                        INSERT INTO reservations(
                            reservation_id, batch_id, container_name, node_id,
                            cores, memory_mb, status, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, 'active', ?)
                        """,
                        (rid, batch_id, spec.name, asg.node_id,
                         spec.cores, asg.memory_mb, created_at),
                    )
                    for pk, info in zip(asg.core_pks, core_info_rows):
                        conn.execute(
                            """
                            INSERT INTO reservation_cores(
                                reservation_id, core_pk, node_id,
                                physical_core_id, logical_cpus)
                            VALUES (?, ?, ?, ?, ?)
                            """,
                            (rid, pk, info["node_id"],
                             info["physical_core_id"],
                             info["logical_cpus"]),
                        )
                        # Hard exclusivity guarantee.
                        conn.execute(
                            "INSERT INTO occupied_cores(core_pk, reservation_id) "
                            "VALUES (?, ?)",
                            (pk, rid),
                        )

                    reserved.append({
                        "reservation_id": rid,
                        "batch_id": batch_id,
                        "container_name": spec.name,
                        "node_id": asg.node_id,
                        "cores": spec.cores,
                        "memory_mb": asg.memory_mb,
                        "logical_cpus": cpus,
                        "cpuset": format_cpuset(cpus),
                        "physical_cores": sorted(
                            core_descriptors,
                            key=lambda d: d["physical_core_id"]),
                        "status": "active",
                        "created_at": created_at,
                    })

                conn.execute("COMMIT")
            except AllocationError:
                conn.execute("ROLLBACK")
                raise
            except sqlite3.IntegrityError as exc:
                conn.execute("ROLLBACK")
                # Core uniqueness violation from a cross-process race.
                log.warning("integrity error while reserving batch: %s", exc)
                raise AllocationError(
                    "concurrent reservation took the last required core(s); "
                    "whole batch rejected, retry with current capacity"
                ) from exc
            except sqlite3.OperationalError as exc:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise ServiceBusyError("database busy, retry") from exc
            finally:
                conn.close()

        return {
            "batch_id": batch_id,
            "status": "reserved",
            "container_count": len(reserved),
            "containers": reserved,
        }

    def release_reservation(self, reservation_id: str) -> dict[str, Any]:
        """Release a single order. Idempotent for already-released orders."""
        changed = False
        with self._write_lock:
            conn = self._connect()
            try:
                try:
                    conn.execute("BEGIN IMMEDIATE")
                except sqlite3.OperationalError as exc:
                    raise ServiceBusyError("database busy, retry") from exc
                row = conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id = ?",
                    (reservation_id,),
                ).fetchone()
                if row is None:
                    conn.execute("ROLLBACK")
                    raise NotFoundError(f"unknown reservation {reservation_id}")

                changed = row["status"] == "active"
                if changed:
                    released_at = utc_now_iso()
                    conn.execute(
                        "UPDATE reservations SET status = 'released', "
                        "released_at = ? WHERE reservation_id = ?",
                        (released_at, reservation_id),
                    )
                    conn.execute(
                        "DELETE FROM occupied_cores WHERE reservation_id = ?",
                        (reservation_id,),
                    )
                conn.execute("COMMIT")
            except sqlite3.OperationalError as exc:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise ServiceBusyError("database busy, retry") from exc
            finally:
                conn.close()

        result = self.get_reservation(reservation_id)
        result["changed"] = changed
        return result

    def release_batch(self, batch_id: str) -> dict[str, Any]:
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                brow = conn.execute(
                    "SELECT * FROM batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
                if brow is None:
                    conn.execute("ROLLBACK")
                    raise NotFoundError(f"unknown batch {batch_id}")
                rows = conn.execute(
                    "SELECT reservation_id FROM reservations "
                    "WHERE batch_id = ? AND status = 'active'",
                    (batch_id,),
                ).fetchall()
                ids = [r["reservation_id"] for r in rows]
                released_at = utc_now_iso()
                for rid in ids:
                    conn.execute(
                        "UPDATE reservations SET status = 'released', "
                        "released_at = ? WHERE reservation_id = ?",
                        (released_at, rid),
                    )
                    conn.execute(
                        "DELETE FROM occupied_cores WHERE reservation_id = ?", (rid,)
                    )
                conn.execute("COMMIT")
            finally:
                conn.close()
        return {
            "batch_id": batch_id,
            "released_count": len(ids),
            "reservation_ids": ids,
        }

    # ---------- queries ----------

    def _reservation_dict(self, conn: sqlite3.Connection,
                          row: sqlite3.Row) -> dict[str, Any]:
        core_rows = conn.execute(
            "SELECT physical_core_id, logical_cpus FROM reservation_cores "
            "WHERE reservation_id = ? ORDER BY physical_core_id",
            (row["reservation_id"],),
        ).fetchall()
        descriptors = [
            {
                "physical_core_id": cr["physical_core_id"],
                "logical_cpus": json.loads(cr["logical_cpus"]),
            }
            for cr in core_rows
        ]
        cpus = sorted(cpu for d in descriptors for cpu in d["logical_cpus"])
        return {
            "reservation_id": row["reservation_id"],
            "batch_id": row["batch_id"],
            "container_name": row["container_name"],
            "node_id": row["node_id"],
            "cores": row["cores"],
            "memory_mb": row["memory_mb"],
            "status": row["status"],
            "created_at": row["created_at"],
            "released_at": row["released_at"],
            "logical_cpus": cpus,
            "cpuset": format_cpuset(cpus),
            "physical_cores": descriptors,
        }

    def get_reservation(self, reservation_id: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM reservations WHERE reservation_id = ?",
                (reservation_id,),
            ).fetchone()
            if row is None:
                raise NotFoundError(f"unknown reservation {reservation_id}")
            return self._reservation_dict(conn, row)
        finally:
            conn.close()

    def get_batch(self, batch_id: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            brow = conn.execute(
                "SELECT * FROM batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            if brow is None:
                raise NotFoundError(f"unknown batch {batch_id}")
            rows = conn.execute(
                "SELECT * FROM reservations WHERE batch_id = ? "
                "ORDER BY rowid",
                (batch_id,),
            ).fetchall()
            return {
                "batch_id": batch_id,
                "created_at": brow["created_at"],
                "reservations": [self._reservation_dict(conn, r) for r in rows],
            }
        finally:
            conn.close()

    def list_reservations(self, status: str | None = "active") -> dict[str, Any]:
        conn = self._connect()
        try:
            if status in ("active", "released"):
                rows = conn.execute(
                    "SELECT * FROM reservations WHERE status = ? ORDER BY rowid",
                    (status,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM reservations ORDER BY rowid"
                ).fetchall()
            items = [self._reservation_dict(conn, r) for r in rows]
            return {"count": len(items), "reservations": items}
        finally:
            conn.close()

    def capacity_status(self) -> dict[str, Any]:
        conn = self._connect()
        try:
            nodes_out: list[dict[str, Any]] = []
            snap = {n.node_id: n for n in self._free_snapshot(conn)}
            counts = {
                r["node_id"]: r["c"]
                for r in conn.execute(
                    "SELECT node_id, COUNT(*) AS c FROM reservations "
                    "WHERE status = 'active' GROUP BY node_id"
                ).fetchall()
            }
            for node in self.topology.nodes:
                free = snap[node.node_id]
                free_pk_set = set(free.core_pks)
                free_core_ids: list[int] = []
                free_cpus: list[int] = []
                core_rows = conn.execute(
                    "SELECT core_pk, physical_core_id, logical_cpus "
                    "FROM cores WHERE node_id = ? ORDER BY physical_core_id",
                    (node.node_id,),
                ).fetchall()
                total_cores = len(core_rows)
                for cr in core_rows:
                    if cr["core_pk"] in free_pk_set:
                        free_core_ids.append(cr["physical_core_id"])
                        free_cpus.extend(json.loads(cr["logical_cpus"]))
                used_mem = node.memory_total_mb - free.free_memory_mb
                nodes_out.append({
                    "node_id": node.node_id,
                    "memory_total_mb": node.memory_total_mb,
                    "memory_used_mb": used_mem,
                    "memory_free_mb": free.free_memory_mb,
                    "physical_cores_total": total_cores,
                    "physical_cores_used": total_cores - free.free_cores,
                    "physical_cores_free": free.free_cores,
                    "logical_cpus_total": sum(
                        len(c.logical_cpus) for c in node.cores),
                    "logical_cpus_free": len(free_cpus),
                    "free_physical_core_ids": free_core_ids,
                    "free_logical_cpus": sorted(free_cpus),
                    "active_reservations": counts.get(node.node_id, 0),
                })
            return {
                "node_count": len(nodes_out),
                "max_nodes": 4,
                "nodes": nodes_out,
            }
        finally:
            conn.close()

    def health_check(self) -> bool:
        conn = self._connect()
        try:
            conn.execute("SELECT 1").fetchone()
            return True
        finally:
            conn.close()
