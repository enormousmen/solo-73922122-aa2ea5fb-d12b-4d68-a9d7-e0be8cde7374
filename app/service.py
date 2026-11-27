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


class SwapValidationError(ValueError):
    """The swap/report request is well-formed JSON but not admissible (422)."""

    def __init__(self, message: str, *, code: str, **extra: Any):
        super().__init__(message)
        self.message = message
        self.code = code
        self.extra = extra


class SwapConflictError(RuntimeError):
    """State conflict: a pending operation blocks the request (409)."""

    def __init__(self, message: str, *, code: str, **extra: Any):
        super().__init__(message)
        self.message = message
        self.code = code
        self.extra = extra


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

-- Pending/settled whole-core swap operations. While status='pending' both the
-- old core (still in occupied_cores) and the new core (row below) are excluded
-- from free capacity, mirroring the operator's two-core reservation.
CREATE TABLE IF NOT EXISTS core_swap_operations (
    operation_id        TEXT PRIMARY KEY,
    reservation_id      TEXT NOT NULL REFERENCES reservations(reservation_id),
    node_id             INTEGER NOT NULL,
    old_core_pk         INTEGER NOT NULL REFERENCES cores(core_pk),
    new_core_pk         INTEGER NOT NULL REFERENCES cores(core_pk),
    old_physical_core_id INTEGER NOT NULL,
    new_physical_core_id INTEGER NOT NULL,
    original_cpuset     TEXT NOT NULL,
    target_cpuset       TEXT NOT NULL,
    original_cpus       TEXT NOT NULL,
    target_cpus         TEXT NOT NULL,
    status              TEXT NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'confirmed', 'reverted')),
    last_reported_cpuset TEXT,
    created_at          TEXT NOT NULL,
    settled_at          TEXT
);
CREATE INDEX IF NOT EXISTS idx_swap_reservation
    ON core_swap_operations(reservation_id);

-- At most one pending swap per reservation (SQLite partial unique index).
CREATE UNIQUE INDEX IF NOT EXISTS uq_swap_one_pending_per_reservation
    ON core_swap_operations(reservation_id) WHERE status = 'pending';

-- A new core held by a pending swap can never be picked by another operation.
CREATE UNIQUE INDEX IF NOT EXISTS uq_swap_pending_new_core
    ON core_swap_operations(new_core_pk) WHERE status = 'pending';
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


def parse_cpuset(text: str) -> list[int]:
    """Parse a kernel cpulist (``0-1,16`` or ``0,1,16``) into sorted CPUs."""
    cpus: set[int] = set()
    for part in str(text).strip().split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo_s, hi_s = part.split("-", 1)
            lo, hi = int(lo_s), int(hi_s)
            if hi < lo:
                raise ValueError(f"invalid cpuset range {part!r}")
            cpus.update(range(lo, hi + 1))
        else:
            cpus.add(int(part))
    return sorted(cpus)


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
            AND NOT EXISTS (
                -- New cores held by pending swaps are reserved until settlement.
                SELECT 1 FROM core_swap_operations s
                WHERE s.new_core_pk = c.core_pk AND s.status = 'pending'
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
                    pending = conn.execute(
                        "SELECT operation_id FROM core_swap_operations "
                        "WHERE reservation_id = ? AND status = 'pending'",
                        (reservation_id,),
                    ).fetchall()
                    if pending:
                        conn.execute("ROLLBACK")
                        raise SwapConflictError(
                            f"reservation {reservation_id} has a pending core "
                            "swap operation; settle it before release",
                            code="pending_swap_blocks_release",
                            reservation_id=reservation_id,
                            pending_operation_ids=[r["operation_id"] for r in pending],
                        )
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
                if ids:
                    blocked = conn.execute(
                        "SELECT reservation_id, operation_id "
                        "FROM core_swap_operations WHERE status = 'pending' "
                        f"AND reservation_id IN ({','.join('?' for _ in ids)})",
                        ids,
                    ).fetchall()
                    if blocked:
                        conn.execute("ROLLBACK")
                        raise SwapConflictError(
                            f"batch {batch_id} contains reservations with pending "
                            "core swap operations; whole release rejected",
                            code="pending_swap_blocks_release",
                            batch_id=batch_id,
                            blocked_reservations=[
                                {"reservation_id": r["reservation_id"],
                                 "operation_id": r["operation_id"]}
                                for r in blocked],
                        )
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

    # ---------- whole-core swap ----------

    @staticmethod
    def _swap_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "operation_id": row["operation_id"],
            "reservation_id": row["reservation_id"],
            "node_id": row["node_id"],
            "status": row["status"],
            "old_physical_core_id": row["old_physical_core_id"],
            "new_physical_core_id": row["new_physical_core_id"],
            "original_cpuset": row["original_cpuset"],
            "target_cpuset": row["target_cpuset"],
            "original_logical_cpus": json.loads(row["original_cpus"]),
            "target_logical_cpus": json.loads(row["target_cpus"]),
            "last_reported_cpuset": row["last_reported_cpuset"],
            "created_at": row["created_at"],
            "settled_at": row["settled_at"],
        }

    def _get_swap_row(self, conn: sqlite3.Connection,
                      reservation_id: str, operation_id: str) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT * FROM core_swap_operations "
            "WHERE reservation_id = ? AND operation_id = ?",
            (reservation_id, operation_id),
        ).fetchone()

    def create_core_swap(self, reservation_id: str, operation_id: str,
                         old_physical_core_id: int,
                         new_physical_core_id: int) -> dict[str, Any]:
        """Open a pending whole-core swap for an active reservation."""
        with self._write_lock:
            conn = self._connect()
            try:
                try:
                    conn.execute("BEGIN IMMEDIATE")
                except sqlite3.OperationalError as exc:
                    raise ServiceBusyError("database busy, retry") from exc

                existing = self._get_swap_row(conn, reservation_id, operation_id)
                if existing is not None:
                    # Idempotent replay: same id + same parameters -> original op.
                    same = (existing["old_physical_core_id"] == old_physical_core_id
                            and existing["new_physical_core_id"] == new_physical_core_id)
                    conn.execute("ROLLBACK")
                    if not same:
                        raise SwapValidationError(
                            f"operation_id {operation_id!r} already exists for "
                            "reservation with different parameters",
                            code="operation_id_parameter_mismatch",
                            operation_id=operation_id,
                            existing={
                                "old_physical_core_id":
                                    existing["old_physical_core_id"],
                                "new_physical_core_id":
                                    existing["new_physical_core_id"],
                                "status": existing["status"],
                            },
                        )
                    result = self._swap_dict(existing)
                    result["replayed"] = True
                    return result

                rrow = conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id = ?",
                    (reservation_id,),
                ).fetchone()
                if rrow is None:
                    conn.execute("ROLLBACK")
                    raise NotFoundError(f"unknown reservation {reservation_id}")
                if rrow["status"] != "active":
                    conn.execute("ROLLBACK")
                    raise SwapConflictError(
                        f"reservation {reservation_id} is not active",
                        code="reservation_not_active",
                        reservation_id=reservation_id,
                    )

                pending = conn.execute(
                    "SELECT operation_id FROM core_swap_operations "
                    "WHERE reservation_id = ? AND status = 'pending'",
                    (reservation_id,),
                ).fetchone()
                if pending is not None:
                    conn.execute("ROLLBACK")
                    raise SwapConflictError(
                        f"reservation {reservation_id} already has pending swap "
                        f"operation {pending['operation_id']!r}; settle it first",
                        code="pending_swap_exists",
                        reservation_id=reservation_id,
                        pending_operation_id=pending["operation_id"],
                    )

                if old_physical_core_id == new_physical_core_id:
                    conn.execute("ROLLBACK")
                    raise SwapValidationError(
                        "new_physical_core_id must differ from old_physical_core_id",
                        code="identical_cores",
                    )

                # Old core: must be a physical core currently bound to the order.
                old_rc = conn.execute(
                    "SELECT rc.* FROM reservation_cores rc "
                    "JOIN cores c ON c.core_pk = rc.core_pk "
                    "WHERE rc.reservation_id = ? AND rc.physical_core_id = ?",
                    (reservation_id, old_physical_core_id),
                ).fetchone()
                if old_rc is None:
                    conn.execute("ROLLBACK")
                    bound = [r["physical_core_id"] for r in conn.execute(
                        "SELECT physical_core_id FROM reservation_cores "
                        "WHERE reservation_id = ? ORDER BY physical_core_id",
                        (reservation_id,))]
                    raise SwapValidationError(
                        f"old core {old_physical_core_id} is not bound to "
                        f"reservation {reservation_id}",
                        code="old_core_not_on_reservation",
                        old_physical_core_id=old_physical_core_id,
                        bound_physical_core_ids=bound,
                    )
                old_core_pk = old_rc["core_pk"]
                node_id = rrow["node_id"]
                if old_rc["node_id"] != node_id:
                    conn.execute("ROLLBACK")
                    raise SwapValidationError(
                        "old core node does not match reservation node",
                        code="node_mismatch",
                    )

                # New core: same node, exists, and free (not occupied and not
                # already locked by another pending swap).
                new_core = conn.execute(
                    "SELECT * FROM cores WHERE node_id = ? AND physical_core_id = ?",
                    (node_id, new_physical_core_id),
                ).fetchone()
                if new_core is None:
                    conn.execute("ROLLBACK")
                    same_node_core_ids = [r["physical_core_id"] for r in conn.execute(
                        "SELECT physical_core_id FROM cores WHERE node_id = ? "
                        "ORDER BY physical_core_id", (node_id,))]
                    raise SwapValidationError(
                        f"new core {new_physical_core_id} does not exist on node "
                        f"{node_id}",
                        code="new_core_unknown_or_wrong_node",
                        new_physical_core_id=new_physical_core_id,
                        node_id=node_id,
                        node_physical_core_ids=same_node_core_ids,
                    )
                occupied = conn.execute(
                    "SELECT 1 FROM occupied_cores WHERE core_pk = ?",
                    (new_core["core_pk"],),
                ).fetchone()
                held = conn.execute(
                    "SELECT 1 FROM core_swap_operations "
                    "WHERE new_core_pk = ? AND status = 'pending'",
                    (new_core["core_pk"],),
                ).fetchone()
                if occupied is not None or held is not None:
                    conn.execute("ROLLBACK")
                    raise SwapValidationError(
                        f"new core {new_physical_core_id} on node {node_id} is "
                        "not a free whole core",
                        code="new_core_not_free",
                        new_physical_core_id=new_physical_core_id,
                        node_id=node_id,
                    )

                # Build original / target cpuset from the immutable core snapshot.
                bound_rows = conn.execute(
                    "SELECT physical_core_id, logical_cpus, core_pk "
                    "FROM reservation_cores WHERE reservation_id = ? "
                    "ORDER BY physical_core_id",
                    (reservation_id,),
                ).fetchall()
                original_cpus = sorted(
                    cpu for r in bound_rows for cpu in json.loads(r["logical_cpus"]))
                new_cpus = json.loads(new_core["logical_cpus"])
                target_cpus = sorted(
                    (set(original_cpus) - set(json.loads(old_rc["logical_cpus"])))
                    | set(new_cpus)
                )

                created_at = utc_now_iso()
                try:
                    conn.execute(
                        """
                        INSERT INTO core_swap_operations(
                            operation_id, reservation_id, node_id,
                            old_core_pk, new_core_pk,
                            old_physical_core_id, new_physical_core_id,
                            original_cpuset, target_cpuset,
                            original_cpus, target_cpus,
                            status, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?)
                        """,
                        (operation_id, reservation_id, node_id,
                         old_core_pk, new_core["core_pk"],
                         old_physical_core_id, new_physical_core_id,
                         format_cpuset(original_cpus), format_cpuset(target_cpus),
                         json.dumps(original_cpus), json.dumps(target_cpus),
                         created_at),
                    )
                    conn.execute("COMMIT")
                except sqlite3.IntegrityError as exc:
                    conn.execute("ROLLBACK")
                    log.warning("integrity error opening swap: %s", exc)
                    raise SwapConflictError(
                        "concurrent swap operation conflicts; retry with current "
                        "capacity",
                        code="swap_conflict",
                    ) from exc
            except sqlite3.OperationalError as exc:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise ServiceBusyError("database busy, retry") from exc
            finally:
                conn.close()

        conn = self._connect()
        try:
            row = self._get_swap_row(conn, reservation_id, operation_id)
            result = self._swap_dict(row)  # type: ignore[arg-type]
            result["replayed"] = False
            return result
        finally:
            conn.close()

    def report_core_swap(self, reservation_id: str, operation_id: str,
                         effective_cpuset: str) -> dict[str, Any]:
        """Settle a swap according to the runner-reported effective cpuset."""
        try:
            reported = parse_cpuset(effective_cpuset)
        except (ValueError, TypeError) as exc:
            raise SwapValidationError(
                f"invalid effective_cpuset {effective_cpuset!r}: {exc}",
                code="invalid_cpuset",
            ) from exc
        if not reported:
            raise SwapValidationError(
                "effective_cpuset must contain at least one logical CPU",
                code="invalid_cpuset",
            )

        with self._write_lock:
            conn = self._connect()
            try:
                try:
                    conn.execute("BEGIN IMMEDIATE")
                except sqlite3.OperationalError as exc:
                    raise ServiceBusyError("database busy, retry") from exc

                row = self._get_swap_row(conn, reservation_id, operation_id)
                if row is None:
                    conn.execute("ROLLBACK")
                    raise NotFoundError(
                        f"unknown swap operation {operation_id!r} for reservation "
                        f"{reservation_id}")

                # An old report can never settle a later swap: the operation is
                # already settled; return its stored outcome idempotently.
                if row["status"] != "pending":
                    conn.execute("ROLLBACK")
                    result = self._swap_dict(row)
                    result["replayed"] = True
                    return result

                target_set = set(json.loads(row["target_cpus"]))
                original_set = set(json.loads(row["original_cpus"]))
                reported_set = set(reported)
                reported_cpuset = format_cpuset(reported)
                now = utc_now_iso()

                if reported_set == target_set:
                    # Re-bind confirmed: replace the old core with the new core.
                    new_info = self._core_info(conn, row["new_core_pk"])
                    conn.execute(
                        "DELETE FROM reservation_cores "
                        "WHERE reservation_id = ? AND core_pk = ?",
                        (reservation_id, row["old_core_pk"]),
                    )
                    conn.execute(
                        """
                        INSERT INTO reservation_cores(
                            reservation_id, core_pk, node_id,
                            physical_core_id, logical_cpus)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (reservation_id, new_info["core_pk"], new_info["node_id"],
                         new_info["physical_core_id"], new_info["logical_cpus"]),
                    )
                    # Old core goes back to the free pool; new core becomes the
                    # occupied one for this reservation.
                    conn.execute(
                        "DELETE FROM occupied_cores WHERE core_pk = ?",
                        (row["old_core_pk"],),
                    )
                    conn.execute(
                        "INSERT INTO occupied_cores(core_pk, reservation_id) "
                        "VALUES (?, ?)",
                        (row["new_core_pk"], reservation_id),
                    )
                    conn.execute(
                        "UPDATE core_swap_operations SET status='confirmed', "
                        "settled_at=?, last_reported_cpuset=? "
                        "WHERE operation_id=?",
                        (now, reported_cpuset, operation_id),
                    )
                    conn.execute("COMMIT")
                    settled_status = "confirmed"
                elif reported_set == original_set:
                    # Runner ended on the old binding: just release the new core.
                    conn.execute(
                        "UPDATE core_swap_operations SET status='reverted', "
                        "settled_at=?, last_reported_cpuset=? "
                        "WHERE operation_id=?",
                        (now, reported_cpuset, operation_id),
                    )
                    conn.execute("COMMIT")
                    settled_status = "reverted"
                else:
                    # Any other outcome stays pending; remember the latest report.
                    conn.execute(
                        "UPDATE core_swap_operations SET last_reported_cpuset=? "
                        "WHERE operation_id=?",
                        (reported_cpuset, operation_id),
                    )
                    conn.execute("COMMIT")
                    settled_status = "pending"
            except sqlite3.OperationalError as exc:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise ServiceBusyError("database busy, retry") from exc
            finally:
                conn.close()

        conn = self._connect()
        try:
            row = self._get_swap_row(conn, reservation_id, operation_id)
            result = self._swap_dict(row)  # type: ignore[arg-type]
            result["replayed"] = False
            result["settled_this_report"] = settled_status in ("confirmed", "reverted")
            return result
        finally:
            conn.close()

    def get_core_swap(self, reservation_id: str, operation_id: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            row = self._get_swap_row(conn, reservation_id, operation_id)
            if row is None:
                raise NotFoundError(
                    f"unknown swap operation {operation_id!r} for reservation "
                    f"{reservation_id}")
            return self._swap_dict(row)
        finally:
            conn.close()

    def list_core_swaps(self, reservation_id: str | None = None,
                        status: str | None = None) -> dict[str, Any]:
        conn = self._connect()
        try:
            sql = "SELECT * FROM core_swap_operations WHERE 1=1"
            params: list[Any] = []
            if reservation_id is not None:
                sql += " AND reservation_id = ?"
                params.append(reservation_id)
            if status is not None:
                sql += " AND status = ?"
                params.append(status)
            sql += " ORDER BY rowid"
            rows = conn.execute(sql, params).fetchall()
            items = [self._swap_dict(r) for r in rows]
            return {"count": len(items), "operations": items}
        finally:
            conn.close()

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
        result = {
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
        pending = conn.execute(
            "SELECT operation_id, old_physical_core_id, new_physical_core_id, "
            "target_cpuset FROM core_swap_operations "
            "WHERE reservation_id = ? AND status = 'pending' "
            "ORDER BY rowid",
            (row["reservation_id"],),
        ).fetchall()
        result["pending_core_swap"] = (
            {
                "operation_id": pending[0]["operation_id"],
                "old_physical_core_id": pending[0]["old_physical_core_id"],
                "new_physical_core_id": pending[0]["new_physical_core_id"],
                # Query views still show the original binding until settlement.
                "target_cpuset": pending[0]["target_cpuset"],
            }
            if pending else None
        )
        return result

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
            pending_counts = {
                r["node_id"]: r["c"]
                for r in conn.execute(
                    "SELECT node_id, COUNT(*) AS c FROM core_swap_operations "
                    "WHERE status = 'pending' GROUP BY node_id"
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
                    # New cores locked by pending swaps are already excluded
                    # from free_* above; expose the count for observability.
                    "pending_core_swaps": pending_counts.get(node.node_id, 0),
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
