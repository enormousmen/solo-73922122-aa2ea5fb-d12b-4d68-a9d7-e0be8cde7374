"""Whole-core swap API tests.

Covers: pending two-core deduction, idempotent operation ids, report
settlement (confirm / revert / keep-pending), release blocking, restart
continuity, validation errors and capacity accounting.
"""

from __future__ import annotations

import json

import pytest


def _make_reservation(client, *, name="swap-victim", cores=2, node=0, mem=2048):
    resp = client.post("/reservations/batch", json={"containers": [
        {"name": name, "cores": cores, "memory_mb": mem, "node_id": node}]})
    assert resp.status_code == 201, resp.text
    c = resp.json()["containers"][0]
    return c["reservation_id"], c


def _swap(client, rid, op_id, old, new, expected=201):
    resp = client.post(f"/reservations/{rid}/core-swaps", json={
        "operation_id": op_id,
        "old_physical_core_id": old,
        "new_physical_core_id": new,
    })
    assert resp.status_code == expected, resp.text
    return resp.json()


def test_create_swap_returns_full_target_cpuset(client):
    rid, rsv = _make_reservation(client)
    # node0 cores 0,1 bound -> free cores are 2,3. Swap core 0 -> core 2.
    op = _swap(client, rid, "op-1", old=0, new=2)
    assert op["status"] == "pending"
    assert op["replayed"] is False
    assert op["old_physical_core_id"] == 0
    assert op["new_physical_core_id"] == 2
    assert op["node_id"] == 0
    # original: cores 0 ([0,8]) and 1 ([1,9]) -> target replaces [0,8] by [2,10]
    assert op["original_logical_cpus"] == [0, 1, 8, 9]
    assert op["target_logical_cpus"] == [1, 2, 9, 10]
    assert op["original_cpuset"] == "0-1,8-9"
    assert op["target_cpuset"] == "1-2,9-10"
    assert op["settled_at"] is None


def test_pending_swap_deducts_both_cores_from_capacity(client):
    rid, rsv = _make_reservation(client)
    cap0 = client.get("/capacity").json()["nodes"][0]
    assert cap0["physical_cores_free"] == 2  # cores 2,3

    _swap(client, rid, "op-1", old=0, new=2)

    cap = client.get("/capacity").json()["nodes"][0]
    # old core still occupied; new core additionally locked -> only core 3 free
    assert cap["physical_cores_free"] == 1
    assert cap["free_physical_core_ids"] == [3]
    assert cap["pending_core_swaps"] == 1
    assert cap["memory_free_mb"] == cap0["memory_free_mb"]  # memory unchanged

    # A new batch cannot be placed on the locked new core.
    blocked = client.post("/reservations/batch", json={"containers": [
        {"name": "late", "cores": 2, "memory_mb": 256, "node_id": 0}]})
    assert blocked.status_code == 409
    # One core on the same node is still bookable (core 3).
    ok = client.post("/reservations/batch", json={"containers": [
        {"name": "late1", "cores": 1, "memory_mb": 256, "node_id": 0}]})
    assert ok.status_code == 201
    assert ok.json()["containers"][0]["physical_cores"][0][
        "physical_core_id"] == 3


def test_reservation_query_keeps_original_binding_while_pending(client):
    rid, rsv = _make_reservation(client)
    _swap(client, rid, "op-1", old=0, new=2)
    got = client.get(f"/reservations/{rid}").json()
    assert got["cpuset"] == rsv["cpuset"] == "0-1,8-9"
    assert got["logical_cpus"] == [0, 1, 8, 9]
    assert got["pending_core_swap"] == {
        "operation_id": "op-1",
        "old_physical_core_id": 0,
        "new_physical_core_id": 2,
        "target_cpuset": "1-2,9-10",
    }
    # list view carries the same pending marker.
    listed = client.get("/reservations?status=active").json()["reservations"]
    mine = next(r for r in listed if r["reservation_id"] == rid)
    assert mine["pending_core_swap"]["operation_id"] == "op-1"


def test_report_matching_target_confirms_and_returns_old_core(client):
    rid, _ = _make_reservation(client)
    op = _swap(client, rid, "op-1", old=0, new=2)

    rep = client.post(
        f"/reservations/{rid}/core-swaps/op-1/report",
        json={"effective_cpuset": op["target_cpuset"]})
    assert rep.status_code == 200
    body = rep.json()
    assert body["status"] == "confirmed"
    assert body["settled_this_report"] is True
    assert body["settled_at"] is not None

    got = client.get(f"/reservations/{rid}").json()
    assert got["cpuset"] == "1-2,9-10"
    assert got["logical_cpus"] == [1, 2, 9, 10]
    assert {c["physical_core_id"] for c in got["physical_cores"]} == {1, 2}
    assert got["pending_core_swap"] is None

    # old core 0 returned, new core 2 now occupied -> free = {0, 3}
    cap = client.get("/capacity").json()["nodes"][0]
    assert cap["physical_cores_free"] == 2
    assert cap["free_physical_core_ids"] == [0, 3]
    assert cap["pending_core_swaps"] == 0

    # The returned old core can be reserved again.
    again = client.post("/reservations/batch", json={"containers": [
        {"name": "reuse-old", "cores": 1, "memory_mb": 256, "node_id": 0}]})
    assert again.status_code == 201
    assert again.json()["containers"][0]["physical_cores"][0][
        "physical_core_id"] == 0


def test_report_matching_original_reverts_and_only_releases_new_core(client):
    rid, _ = _make_reservation(client)
    op = _swap(client, rid, "op-1", old=0, new=2)

    rep = client.post(
        f"/reservations/{rid}/core-swaps/op-1/report",
        json={"effective_cpuset": op["original_cpuset"]})
    assert rep.status_code == 200
    assert rep.json()["status"] == "reverted"
    assert rep.json()["settled_this_report"] is True

    got = client.get(f"/reservations/{rid}").json()
    assert got["cpuset"] == "0-1,8-9"  # binding untouched
    assert {c["physical_core_id"] for c in got["physical_cores"]} == {0, 1}

    # new core released again -> free back to {2, 3}
    cap = client.get("/capacity").json()["nodes"][0]
    assert cap["physical_cores_free"] == 2
    assert cap["free_physical_core_ids"] == [2, 3]


def test_other_report_keeps_pending_and_remembers_report(client):
    rid, _ = _make_reservation(client)
    op = _swap(client, rid, "op-1", old=0, new=2)

    rep = client.post(
        f"/reservations/{rid}/core-swaps/op-1/report",
        json={"effective_cpuset": "0-3,8-11"})
    assert rep.status_code == 200
    body = rep.json()
    assert body["status"] == "pending"
    assert body["settled_this_report"] is False
    assert body["last_reported_cpuset"] == "0-3,8-11"

    # Both cores stay deducted and release stays blocked.
    cap = client.get("/capacity").json()["nodes"][0]
    assert cap["physical_cores_free"] == 1
    assert client.post(f"/reservations/{rid}/release").status_code == 409

    # A later, correct report can still settle the same operation.
    rep2 = client.post(
        f"/reservations/{rid}/core-swaps/op-1/report",
        json={"effective_cpuset": op["target_cpuset"]})
    assert rep2.json()["status"] == "confirmed"
    assert client.get(
        f"/reservations/{rid}/core-swaps/op-1").json()["status"] == "confirmed"


def test_same_operation_id_replay_returns_original_operation(client):
    rid, _ = _make_reservation(client)
    op1 = _swap(client, rid, "op-1", old=0, new=2)
    again = _swap(client, rid, "op-1", old=0, new=2)
    assert again["replayed"] is True
    assert again["created_at"] == op1["created_at"]
    assert again["status"] == "pending"


def test_same_operation_id_different_parameters_rejected(client):
    rid, _ = _make_reservation(client)
    _swap(client, rid, "op-1", old=0, new=2)
    resp = client.post(f"/reservations/{rid}/core-swaps", json={
        "operation_id": "op-1",
        "old_physical_core_id": 1,
        "new_physical_core_id": 2,
    })
    assert resp.status_code == 422
    assert resp.json()["detail"]["error"] == "operation_id_parameter_mismatch"


def test_only_one_pending_swap_per_reservation(client):
    rid, _ = _make_reservation(client)
    _swap(client, rid, "op-1", old=0, new=2)
    resp = client.post(f"/reservations/{rid}/core-swaps", json={
        "operation_id": "op-2",
        "old_physical_core_id": 1,
        "new_physical_core_id": 3,
    })
    assert resp.status_code == 409
    assert resp.json()["detail"]["error"] == "pending_swap_exists"

    # After op-1 settles, a follow-up swap is allowed (old report cannot
    # settle it: each operation id is distinct).
    client.post(f"/reservations/{rid}/core-swaps/op-1/report",
                json={"effective_cpuset": "1-2,9-10"})
    op2 = _swap(client, rid, "op-2", old=1, new=0)
    assert op2["status"] == "pending"
    # current binding is cores {1,2}; swapping 1 -> 0 yields {0,2}
    assert op2["target_logical_cpus"] == [0, 2, 8, 10]


def test_old_report_cannot_settle_later_swap(client):
    rid, _ = _make_reservation(client, cores=1, node=1, mem=1024)
    # node1: core 4 bound; 5,6,7 free. First swap 4 -> 5, then REVERT it,
    # so the binding stays on core 4 and core 5 is released.
    op1 = _swap(client, rid, "op-1", old=4, new=5)
    r1 = client.post(f"/reservations/{rid}/core-swaps/op-1/report",
                     json={"effective_cpuset": op1["original_cpuset"]})
    assert r1.json()["status"] == "reverted"
    # Second swap 4 -> 6 (pending). Its original is [4,12], target [6,14].
    op2 = _swap(client, rid, "op-2", old=4, new=6)
    assert op2["original_cpuset"] == "4,12"
    assert op2["target_cpuset"] == "6,14"
    # Replaying op-1's OLD target cpuset [5,13] matches neither op-2's target
    # nor its original -> it must remain pending and the binding is untouched.
    rep = client.post(f"/reservations/{rid}/core-swaps/op-2/report",
                      json={"effective_cpuset": op1["target_cpuset"]})
    assert rep.json()["status"] == "pending"
    got = client.get(f"/reservations/{rid}").json()
    assert got["cpuset"] == "4,12"
    # The correct report then settles op-2 normally.
    rep2 = client.post(f"/reservations/{rid}/core-swaps/op-2/report",
                       json={"effective_cpuset": op2["target_cpuset"]})
    assert rep2.json()["status"] == "confirmed"


def test_old_core_must_be_on_reservation(client):
    rid, _ = _make_reservation(client)  # bound cores 0,1
    resp = client.post(f"/reservations/{rid}/core-swaps", json={
        "operation_id": "op-bad",
        "old_physical_core_id": 2,  # free, not bound
        "new_physical_core_id": 3,
    })
    assert resp.status_code == 422
    assert resp.json()["detail"]["error"] == "old_core_not_on_reservation"


def test_new_core_must_be_free_same_node(client):
    rid, _ = _make_reservation(client)  # node0: 0,1 occupied; 2,3 free
    # same node but already occupied
    resp = client.post(f"/reservations/{rid}/core-swaps", json={
        "operation_id": "op-bad1",
        "old_physical_core_id": 0,
        "new_physical_core_id": 1,
    })
    assert resp.status_code == 422
    assert resp.json()["detail"]["error"] == "new_core_not_free"

    # core from the other NUMA node -> unknown on this node
    resp = client.post(f"/reservations/{rid}/core-swaps", json={
        "operation_id": "op-bad2",
        "old_physical_core_id": 0,
        "new_physical_core_id": 4,
    })
    assert resp.status_code == 422
    assert resp.json()["detail"]["error"] == "new_core_unknown_or_wrong_node"

    # nonexistent physical core id
    resp = client.post(f"/reservations/{rid}/core-swaps", json={
        "operation_id": "op-bad3",
        "old_physical_core_id": 0,
        "new_physical_core_id": 99,
    })
    assert resp.status_code == 422
    assert resp.json()["detail"]["error"] == "new_core_unknown_or_wrong_node"


def test_new_core_locked_by_another_pending_swap_rejected(client):
    # Two 1-core reservations on node1: bound cores 4 and 5; cores 6,7 free.
    first = client.post("/reservations/batch", json={"containers": [
        {"name": "a", "cores": 1, "memory_mb": 256, "node_id": 1}]}
    ).json()["containers"][0]["reservation_id"]
    second = client.post("/reservations/batch", json={"containers": [
        {"name": "b", "cores": 1, "memory_mb": 256, "node_id": 1}]}
    ).json()["containers"][0]["reservation_id"]
    # First order locks free core 6.
    _swap(client, first, "op-a", old=4, new=6)
    # Second order (bound core 5) cannot target the same free core 6.
    resp = client.post(f"/reservations/{second}/core-swaps", json={
        "operation_id": "op-b",
        "old_physical_core_id": 5,
        "new_physical_core_id": 6,
    })
    assert resp.status_code == 422
    assert resp.json()["detail"]["error"] == "new_core_not_free"
    # But the other free core 7 is still selectable.
    ok = _swap(client, second, "op-c", old=5, new=7)
    assert ok["status"] == "pending"


def test_release_single_and_batch_blocked_while_swap_pending(client):
    body = client.post("/reservations/batch", json={"containers": [
        {"name": "g1", "cores": 1, "memory_mb": 256, "node_id": 1},
        {"name": "g2", "cores": 1, "memory_mb": 256, "node_id": 1},
    ]}).json()
    bid = body["batch_id"]
    rid1, rid2 = (c["reservation_id"] for c in body["containers"])
    # node1 cores 4,5 bound; swap 4 -> 6 (pending).
    _swap(client, rid1, "op-g", old=4, new=6)

    rel = client.post(f"/reservations/{rid1}/release")
    assert rel.status_code == 409
    detail = rel.json()["detail"]
    assert detail["error"] == "pending_swap_blocks_release"
    assert detail["pending_operation_ids"] == ["op-g"]

    # Whole batch release is rejected even though rid2 has no pending swap.
    brel = client.post(f"/batches/{bid}/release")
    assert brel.status_code == 409
    assert brel.json()["detail"]["error"] == "pending_swap_blocks_release"

    # Settle, then both releases succeed.
    # rid1 was on core 4 ([4,12]); target after 4 -> 6 is [6,14].
    client.post(f"/reservations/{rid1}/core-swaps/op-g/report",
                json={"effective_cpuset": "6,14"})
    assert client.post(f"/reservations/{rid1}/release").status_code == 200
    assert client.post(f"/batches/{bid}/release").json()["released_count"] == 1


def test_swap_on_released_or_unknown_reservation(client):
    rid, _ = _make_reservation(client)
    client.post(f"/reservations/{rid}/release")
    resp = client.post(f"/reservations/{rid}/core-swaps", json={
        "operation_id": "op-late",
        "old_physical_core_id": 0,
        "new_physical_core_id": 2,
    })
    assert resp.status_code == 409
    assert resp.json()["detail"]["error"] == "reservation_not_active"

    assert client.post("/reservations/rsv_missing/core-swaps", json={
        "operation_id": "op-x",
        "old_physical_core_id": 0,
        "new_physical_core_id": 2,
    }).status_code == 404

    assert client.post(
        "/reservations/rsv_missing/core-swaps/op-x/report",
        json={"effective_cpuset": "0"}).status_code == 404


def test_report_endpoint_validation(client):
    rid, _ = _make_reservation(client)
    _swap(client, rid, "op-1", old=0, new=2)
    # malformed cpuset
    resp = client.post(
        f"/reservations/{rid}/core-swaps/op-1/report",
        json={"effective_cpuset": "not-a-cpuset"})
    assert resp.status_code == 422
    assert resp.json()["detail"]["error"] == "invalid_cpuset"
    # unknown operation
    assert client.post(
        f"/reservations/{rid}/core-swaps/nope/report",
        json={"effective_cpuset": "0,8"}).status_code == 404
    # missing body field -> pydantic 422
    assert client.post(
        f"/reservations/{rid}/core-swaps/op-1/report",
        json={"cpuset_typo": "0,8"}).status_code == 422


def test_request_aliases_and_identical_core_rejection(client):
    rid, _ = _make_reservation(client)
    resp = client.post(f"/reservations/{rid}/core-swaps", json={
        "op_id": "op-alias", "old_core": 0, "new_core": 2})
    assert resp.status_code == 201, resp.text
    assert resp.json()["operation_id"] == "op-alias"

    resp = client.post(f"/reservations/{rid}/core-swaps", json={
        "operation_id": "op-same",
        "old_physical_core_id": 1,
        "new_physical_core_id": 1,
    })
    assert resp.status_code == 422  # pydantic model-level rejection


def test_pending_swap_survives_restart_and_can_settle(db_path, topo_file):
    from fastapi.testclient import TestClient

    from app.main import create_app

    app1 = create_app(db_path=db_path, topology_file=topo_file,
                      topology_source="file")
    with TestClient(app1) as c1:
        rid = c1.post("/reservations/batch", json={"containers": [
            {"name": "durable", "cores": 2, "memory_mb": 2048,
             "node_id": 0}]}).json()["containers"][0]["reservation_id"]
        op = _swap(c1, rid, "op-restart", old=0, new=2)
        cap = c1.get("/capacity").json()["nodes"][0]
        assert cap["physical_cores_free"] == 1

    # Restart against the same SQLite file and identical topology.
    app2 = create_app(db_path=db_path, topology_file=topo_file,
                      topology_source="file")
    with TestClient(app2) as c2:
        got = c2.get(f"/reservations/{rid}").json()
        assert got["cpuset"] == "0-1,8-9"  # still original
        assert got["pending_core_swap"]["operation_id"] == "op-restart"
        cap = c2.get("/capacity").json()["nodes"][0]
        assert cap["physical_cores_free"] == 1  # new core still locked
        # Runner reports after restart.
        rep = c2.post(
            f"/reservations/{rid}/core-swaps/op-restart/report",
            json={"effective_cpuset": op["target_cpuset"]})
        assert rep.json()["status"] == "confirmed"
        got = c2.get(f"/reservations/{rid}").json()
        assert got["cpuset"] == "1-2,9-10"


def test_list_and_get_swap_operations(client):
    rid, _ = _make_reservation(client)
    _swap(client, rid, "op-list", old=0, new=2)
    listed = client.get("/core-swaps").json()
    assert listed["count"] == 1
    assert listed["operations"][0]["operation_id"] == "op-list"

    scoped = client.get(f"/core-swaps?reservation_id={rid}").json()
    assert scoped["count"] == 1
    pending = client.get("/core-swaps?status=pending").json()
    assert pending["count"] == 1
    confirmed = client.get("/core-swaps?status=confirmed").json()
    assert confirmed["count"] == 0

    one = client.get(f"/reservations/{rid}/core-swaps/op-list").json()
    assert one["target_cpuset"] == "1-2,9-10"
    assert client.get(
        f"/reservations/{rid}/core-swaps/nope").status_code == 404


def test_full_second_swap_after_confirm_keeps_invariants(client):
    rid, _ = _make_reservation(client, cores=1, node=1, mem=1024)
    # node1: core 4 bound, cores 5,6,7 free. 4 -> 5, confirm; then 5 -> 6.
    op1 = _swap(client, rid, "s1", old=4, new=5)
    client.post(f"/reservations/{rid}/core-swaps/s1/report",
                json={"effective_cpuset": op1["target_cpuset"]})
    op2 = _swap(client, rid, "s2", old=5, new=6)
    assert op2["original_cpuset"] == "5,13"
    assert op2["target_cpuset"] == "6,14"
    client.post(f"/reservations/{rid}/core-swaps/s2/report",
                json={"effective_cpuset": op2["target_cpuset"]})
    got = client.get(f"/reservations/{rid}").json()
    assert got["cpuset"] == "6,14"
    cap = client.get("/capacity").json()["nodes"][1]
    # cores 4,5 returned, 6 occupied -> free {4,5,7}
    assert cap["free_physical_core_ids"] == [4, 5, 7]


def test_swap_never_changes_memory_accounting(client):
    rid, rsv = _make_reservation(client, mem=3000)
    before = client.get("/capacity").json()["nodes"][0]
    op = _swap(client, rid, "mem-op", old=0, new=2)
    during = client.get("/capacity").json()["nodes"][0]
    assert during["memory_used_mb"] == before["memory_used_mb"] == 3000
    assert during["memory_free_mb"] == before["memory_free_mb"]
    client.post(f"/reservations/{rid}/core-swaps/mem-op/report",
                json={"effective_cpuset": op["target_cpuset"]})
    after = client.get(f"/reservations/{rid}").json()
    assert after["memory_mb"] == 3000
    cap_after = client.get("/capacity").json()["nodes"][0]
    assert cap_after["memory_used_mb"] == 3000


def test_reverted_swap_releases_new_core_for_fresh_batch(client):
    # Occupy node0 cores 0,1; pending swap 0 -> 2, then revert.
    rid, _ = _make_reservation(client, cores=2, mem=2048)
    op = _swap(client, rid, "rev-op", old=0, new=2)
    # While pending, a 2-core batch on node0 (only core 3 free) is rejected.
    assert client.post("/reservations/batch", json={"containers": [
        {"name": "blocked", "cores": 2, "memory_mb": 256, "node_id": 0}]}
    ).status_code == 409
    # Revert: new core 2 released -> cores 2,3 free again.
    rep = client.post(
        f"/reservations/{rid}/core-swaps/rev-op/report",
        json={"effective_cpuset": op["original_cpuset"]})
    assert rep.json()["status"] == "reverted"
    ok = client.post("/reservations/batch", json={"containers": [
        {"name": "after-revert", "cores": 2, "memory_mb": 256, "node_id": 0}]})
    assert ok.status_code == 201
    assert {c["physical_core_id"]
            for c in ok.json()["containers"][0]["physical_cores"]} == {2, 3}


def test_swap_creation_accepts_alias_field_names(client):
    rid, _ = _make_reservation(client)
    resp = client.post(f"/reservations/{rid}/core-swaps", json={
        "operation": "alias-op",
        "from_core": 0,
        "to_core": 2,
    })
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["operation_id"] == "alias-op"
    assert body["old_physical_core_id"] == 0
    assert body["new_physical_core_id"] == 2
    # report alias accepted too
    rep = client.post(
        f"/reservations/{rid}/core-swaps/alias-op/report",
        json={"cpuset": body["target_cpuset"]})
    assert rep.status_code == 200 and rep.json()["status"] == "confirmed"
