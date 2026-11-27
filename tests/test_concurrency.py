"""Concurrency correctness: exact winners under a barrier + DB invariants."""

from __future__ import annotations

import json
import socket
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import pytest

from app.allocator import AllocationError


def _active_core_owner_rows(service):
    conn = service._connect()
    try:
        return conn.execute(
            "SELECT oc.core_pk AS pk, oc.reservation_id AS rid, "
            "       rc.logical_cpus AS cpus "
            "FROM occupied_cores oc "
            "JOIN reservation_cores rc "
            "  ON rc.core_pk = oc.core_pk AND rc.reservation_id = oc.reservation_id"
        ).fetchall()
    finally:
        conn.close()


def assert_db_invariants(service, topology):
    conn = service._connect()
    try:
        # 1) occupied_cores never duplicates a core (PK already guarantees,
        #    but verify counts against active reservation definitions).
        occ = conn.execute("SELECT core_pk, reservation_id FROM occupied_cores").fetchall()
        assert len(occ) == len({r["core_pk"] for r in occ})

        active = conn.execute(
            "SELECT reservation_id, node_id, cores, memory_mb "
            "FROM reservations WHERE status='active'"
        ).fetchall()
        expected_occ = sum(r["cores"] for r in active)
        assert len(occ) == expected_occ

        # every occupied row points at an active reservation
        active_ids = {r["reservation_id"] for r in active}
        assert all(r["reservation_id"] in active_ids for r in occ)

        # 2) logical CPUs of active reservations are globally disjoint
        rows = conn.execute(
            """
            SELECT rc.reservation_id AS rid, rc.logical_cpus AS cpus
            FROM reservation_cores rc
            JOIN reservations r ON r.reservation_id = rc.reservation_id
            WHERE r.status = 'active'
            """
        ).fetchall()
        owner: dict[int, str] = {}
        for row in rows:
            for cpu in json.loads(row["cpus"]):
                assert cpu not in owner, f"cpu {cpu} double booked"
                owner[cpu] = row["rid"]

        # 3) node memory never overcommitted
        for r in conn.execute("SELECT node_id, memory_total_mb FROM nodes"):
            used = conn.execute(
                "SELECT COALESCE(SUM(memory_mb),0) AS s FROM reservations "
                "WHERE status='active' AND node_id=?", (r["node_id"],)
            ).fetchone()["s"]
            assert used <= r["memory_total_mb"]

        # 4) swap invariants:
        #    a) a pending new core is never simultaneously occupied;
        #    b) a pending old core still belongs to its reservation;
        #    c) no two pending operations lock the same new core (PK index,
        #       verified explicitly);
        #    d) at most one pending operation per reservation.
        pending = conn.execute(
            "SELECT * FROM core_swap_operations WHERE status='pending'"
        ).fetchall()
        occupied_pks = {r["core_pk"] for r in conn.execute(
            "SELECT core_pk FROM occupied_cores")}
        new_locked = [r["new_core_pk"] for r in pending]
        assert len(new_locked) == len(set(new_locked))
        assert occupied_pks.isdisjoint(new_locked)
        per_rsv: dict[str, int] = {}
        for r in pending:
            per_rsv[r["reservation_id"]] = per_rsv.get(r["reservation_id"], 0) + 1
            assert all(v == 1 for v in per_rsv.values())
            bound = {x["core_pk"] for x in conn.execute(
                "SELECT core_pk FROM reservation_cores WHERE reservation_id=?",
                (r["reservation_id"],))}
            assert r["old_core_pk"] in bound
            assert r["new_core_pk"] not in bound
            # old and new on the same node
            nodes = {x["node_id"] for x in conn.execute(
                "SELECT node_id FROM cores WHERE core_pk IN (?, ?)",
                (r["old_core_pk"], r["new_core_pk"]))}
            assert nodes == {r["node_id"]}
    finally:
        conn.close()


def test_concurrent_single_orders_exact_winners(service):
    n_threads = 16
    barrier = threading.Barrier(n_threads)
    outcomes: list[str | Exception] = []
    lock = threading.Lock()

    def worker():
        barrier.wait()
        try:
            service.create_batch([
                {"cores": 1, "memory_mb": 1024, "node_id": 0}])
            with lock:
                outcomes.append("win")
        except AllocationError:
            with lock:
                outcomes.append("lose")

    threads = [threading.Thread(target=worker) for _ in range(n_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert outcomes.count("win") == 4   # node0 has exactly 4 free cores
    assert outcomes.count("lose") == 12
    assert_db_invariants(service, service.topology)


def test_concurrent_batches_atomically_win_or_lose(service):
    n_threads = 10
    barrier = threading.Barrier(n_threads)
    wins = []
    loses = []
    lock = threading.Lock()

    def worker(i):
        barrier.wait()
        try:
            body = service.create_batch([
                {"name": f"r{i}a", "cores": 1, "memory_mb": 512, "node_id": 1},
                {"name": f"r{i}b", "cores": 1, "memory_mb": 512, "node_id": 1},
            ])
            with lock:
                wins.append(body)
        except AllocationError:
            with lock:
                loses.append(i)

    ts = [threading.Thread(target=worker, args=(i,)) for i in range(n_threads)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()

    # node1 has 4 cores -> exactly two 2-core batches fit.
    assert len(wins) == 2
    assert len(loses) == 8
    # every winning batch has both containers recorded
    assert all(len(w["containers"]) == 2 for w in wins)
    assert_db_invariants(service, service.topology)

    # losing batches left no trace beyond batches table? batches rows are only
    # inserted after planning succeeds, so count must equal winners.
    conn = service._connect()
    try:
        n_batches = conn.execute("SELECT COUNT(*) c FROM batches").fetchone()["c"]
        n_rsv = conn.execute("SELECT COUNT(*) c FROM reservations").fetchone()["c"]
    finally:
        conn.close()
    assert n_batches == 2
    assert n_rsv == 4


def test_concurrent_reserve_and_release_stress(service):
    # Pre-fill node0 with four 1-core orders that workers will release.
    pre_ids = [
        service.create_batch([{"cores": 1, "memory_mb": 256, "node_id": 0}])
        ["containers"][0]["reservation_id"]
        for _ in range(4)
    ]
    active_ids: list[str] = list(pre_ids)
    id_lock = threading.Lock()
    stop = threading.Event()

    def worker(seed):
        i = 0
        while not stop.is_set() and i < 25:
            i += 1
            try:
                body = service.create_batch([
                    {"cores": 1, "memory_mb": 256, "node_id": 0}])
                rid = body["containers"][0]["reservation_id"]
                with id_lock:
                    active_ids.append(rid)
            except AllocationError:
                pass
            # Release some arbitrary order concurrently with new reserves.
            if i % 2 == 0:
                with id_lock:
                    rid = active_ids.pop() if active_ids else None
                if rid:
                    try:
                        service.release_reservation(rid)
                    except Exception:
                        pass

    ts = [threading.Thread(target=worker, args=(k,)) for k in range(8)]
    for t in ts:
        t.start()
    time.sleep(2.0)
    stop.set()
    for t in ts:
        t.join()

    assert_db_invariants(service, service.topology)

    # Drain everything that is still active; eventually the node must return
    # to fully free and invariants keep holding.
    conn = service._connect()
    try:
        remaining = [r["reservation_id"] for r in conn.execute(
            "SELECT reservation_id FROM reservations WHERE status='active'")]
    finally:
        conn.close()
    for rid in remaining:
        service.release_reservation(rid)
    cap = service.capacity_status()["nodes"][0]
    assert cap["physical_cores_free"] == 4
    assert cap["memory_free_mb"] == 8192
    assert_db_invariants(service, service.topology)


# ---------------------------------------------------------------------------
# Real HTTP concurrency through a live uvicorn server on an ephemeral port.
# ---------------------------------------------------------------------------

def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _http_post_json(url: str, payload: dict) -> int:
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        return exc.code


def test_http_concurrent_scramble_with_live_uvicorn(app):
    uvicorn = pytest.importorskip("uvicorn")
    port = _free_port()
    config = uvicorn.Config(app, host="127.0.0.1", port=port,
                            log_level="error", workers=1)
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.time() + 10
        while time.time() < deadline and not getattr(server, "started", False):
            time.sleep(0.05)
        assert server.started

        n = 8
        barrier = threading.Barrier(n)

        def hit():
            barrier.wait()
            return _http_post_json(
                f"http://127.0.0.1:{port}/reservations/batch",
                {"containers": [
                    {"cores": 1, "memory_mb": 1024, "node_id": 0}
                ]})

        with ThreadPoolExecutor(max_workers=n) as pool:
            codes = list(pool.map(lambda _: hit(), range(n)))

        assert codes.count(201) == 4
        assert codes.count(409) == 4
        assert_db_invariants(app.state.service, app.state.topology)
    finally:
        server.should_exit = True
        thread.join(timeout=10)


def test_concurrent_swaps_on_same_reservation_one_wins(service):
    # One 1-core reservation on node0; many threads open swaps 0 -> same core.
    rid = service.create_batch([
        {"cores": 1, "memory_mb": 256, "node_id": 0}])["containers"][0][
        "reservation_id"]
    n = 8
    barrier = threading.Barrier(n)
    outcomes: list[str] = []
    lock = threading.Lock()

    def worker(i):
        barrier.wait()
        try:
            service.create_core_swap(rid, f"op-{i}", 0, 2)
            with lock:
                outcomes.append("win")
        except Exception as exc:  # SwapConflictError / SwapValidationError
            with lock:
                outcomes.append(type(exc).__name__)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert outcomes.count("win") == 1
    assert len(outcomes) == n
    conn = service._connect()
    try:
        pending = conn.execute(
            "SELECT COUNT(*) c FROM core_swap_operations WHERE status='pending'"
        ).fetchone()["c"]
        assert pending == 1
    finally:
        conn.close()
    assert_db_invariants(service, service.topology)


def test_concurrent_swaps_race_for_same_free_core(service):
    # Two reservations bound to cores 0 and 1; both want free core 2.
    rids = [
        service.create_batch([
            {"cores": 1, "memory_mb": 256, "node_id": 0}
        ])["containers"][0]["reservation_id"]
        for _ in range(2)
    ]
    barrier = threading.Barrier(2)
    results: dict[str, str] = {}
    lock = threading.Lock()

    def worker(i):
        rid = rids[i]
        old = 0 if i == 0 else 1
        barrier.wait()
        try:
            service.create_core_swap(rid, f"op-{i}", old, 2)
            with lock:
                results[rid] = "win"
        except Exception as exc:
            with lock:
                results[rid] = type(exc).__name__

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert list(results.values()).count("win") == 1
    assert_db_invariants(service, service.topology)
    # Exactly one pending operation exists and it locks core 2.
    conn = service._connect()
    try:
        rows = conn.execute(
            "SELECT reservation_id, new_core_pk FROM core_swap_operations "
            "WHERE status='pending'").fetchall()
        assert len(rows) == 1
        locked_pk = rows[0]["new_core_pk"]
        core_id = conn.execute(
            "SELECT physical_core_id FROM cores WHERE core_pk=?", (locked_pk,)
        ).fetchone()["physical_core_id"]
        assert core_id == 2
    finally:
        conn.close()


def test_concurrent_swap_and_reserve_respect_locked_core(service):
    # Reserve cores 0,1; open a pending swap 0 -> 2 (locks core 2).
    rid = service.create_batch([
        {"cores": 2, "memory_mb": 512, "node_id": 0}
    ])["containers"][0]["reservation_id"]
    service.create_core_swap(rid, "op-lock", 0, 2)
    # Concurrent 1-core reservations on node0: only core 3 remains bookable,
    # so exactly one of four racing orders can win.
    n = 4
    barrier = threading.Barrier(n)
    wins = []
    lock = threading.Lock()

    def worker(i):
        barrier.wait()
        try:
            body = service.create_batch([
                {"name": f"race-{i}", "cores": 1, "memory_mb": 256,
                 "node_id": 0}])
            with lock:
                wins.append(body["containers"][0]["reservation_id"])
        except AllocationError:
            pass

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(wins) == 1
    winner_cpus = service.get_reservation(wins[0])["logical_cpus"]
    assert set(winner_cpus) == {3, 11}  # core 3, never the locked core 2
    assert_db_invariants(service, service.topology)
