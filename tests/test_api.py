"""HTTP API tests: batch semantics, same-node property, release, persistence."""

from __future__ import annotations


def test_health_and_topology(client):
    assert client.get("/health").json() == {"status": "ok"}
    topo = client.get("/topology").json()
    assert topo["node_count"] == 2
    assert topo["max_nodes"] == 4
    cap = client.get("/capacity").json()
    assert [n["physical_cores_free"] for n in cap["nodes"]] == [4, 4]
    assert [n["memory_free_mb"] for n in cap["nodes"]] == [8192, 8192]


def test_successful_batch_returns_cpus_and_node(client):
    resp = client.post("/reservations/batch", json={"containers": [
        {"name": "web", "cores": 2, "memory_mb": 2048, "node_id": 0},
        {"name": "db", "cores": 1, "memory_mb": 1024, "node_id": 1},
    ]})
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["container_count"] == 2
    web, db = body["containers"]

    # node0 core 0/1 -> logical [0,8],[1,9] sorted -> [0,1,8,9]
    assert web["node_id"] == 0
    assert web["logical_cpus"] == [0, 1, 8, 9]
    assert web["cpuset"] == "0-1,8-9"
    assert {c["physical_core_id"] for c in web["physical_cores"]} == {0, 1}

    # node1 first free physical core is id 4 -> logical [4,12]
    assert db["node_id"] == 1
    assert db["logical_cpus"] == [4, 12]
    assert db["cpuset"] == "4,12"
    assert web["reservation_id"] != db["reservation_id"]
    assert web["batch_id"] == db["batch_id"]


def test_whole_core_siblings_always_together(client):
    r = client.post("/reservations/batch", json={"containers": [
        {"cores": 1, "memory_mb": 512, "node_id": 0},
    ]}).json()
    cpus = r["containers"][0]["logical_cpus"]
    assert set(cpus) == {0, 8}  # both hyperthreads, not just one


def test_core_exclusivity_between_reservations(client):
    r1 = client.post("/reservations/batch", json={"containers": [
        {"cores": 2, "memory_mb": 512, "node_id": 0}]}).json()
    r2 = client.post("/reservations/batch", json={"containers": [
        {"cores": 2, "memory_mb": 512, "node_id": 0}]}).json()
    c1 = set(r1["containers"][0]["logical_cpus"])
    c2 = set(r2["containers"][0]["logical_cpus"])
    assert c1.isdisjoint(c2)
    assert c1 | c2 == {0, 1, 2, 3, 8, 9, 10, 11}


def test_batch_max_eight_enforced(client):
    ok = client.post("/reservations/batch", json={"containers": [
        {"cores": 1, "memory_mb": 256} for _ in range(8)]})
    # 8 x 1 core fits across 2 nodes x 4 cores.
    assert ok.status_code == 201, ok.text

    too_many = client.post("/reservations/batch", json={"containers": [
        {"cores": 1, "memory_mb": 256} for _ in range(9)]})
    assert too_many.status_code == 422


def test_invalid_core_count_422(client):
    assert client.post("/reservations/batch", json={"containers": [
        {"cores": 0, "memory_mb": 256}]}).status_code == 422
    assert client.post("/reservations/batch", json={"containers": [
        {"cores": 1, "memory_mb": 0}]}).status_code == 422
    assert client.post("/reservations/batch", json={"containers": []}).status_code == 422


def test_whole_batch_rejected_on_core_shortage(client):
    # Occupy all 4 cores of node0.
    full = client.post("/reservations/batch", json={"containers": [
        {"name": "holder", "cores": 4, "memory_mb": 1024, "node_id": 0}]})
    assert full.status_code == 201

    cap_before = client.get("/capacity").json()
    # This batch needs 2 cores on node0 in total -> impossible; the first
    # container alone would fit on node1 but pinning forces node0.
    resp = client.post("/reservations/batch", json={"containers": [
        {"name": "would-fit-elsewhere", "cores": 1, "memory_mb": 512,
         "node_id": 0},
        {"name": "impossible", "cores": 1, "memory_mb": 512, "node_id": 0},
    ]})
    assert resp.status_code == 409
    assert resp.json()["detail"]["error"] == "insufficient_capacity"

    cap_after = client.get("/capacity").json()
    assert cap_before == cap_after
    active = client.get("/reservations?status=active").json()["reservations"]
    assert len(active) == 1
    assert active[0]["container_name"] == "holder"


def test_whole_batch_rejected_on_memory_sum(client):
    # Two containers individually <= 8192 but summed over the node capacity.
    resp = client.post("/reservations/batch", json={"containers": [
        {"cores": 1, "memory_mb": 5000, "node_id": 1},
        {"cores": 1, "memory_mb": 4000, "node_id": 1},
    ]})
    assert resp.status_code == 409
    active = client.get("/reservations?status=all").json()["reservations"]
    assert active == []


def test_memory_and_cores_must_be_same_node(client):
    # node0 has cores but reserve its memory nearly full first.
    r = client.post("/reservations/batch", json={"containers": [
        {"cores": 1, "memory_mb": 7000, "node_id": 0}]})
    assert r.status_code == 201
    # 2 cores still free, but only 1192 MB local memory: 2048 request fails
    # even though another node has memory+cores, because pin is explicit.
    bad = client.post("/reservations/batch", json={"containers": [
        {"cores": 2, "memory_mb": 2048, "node_id": 0}]})
    assert bad.status_code == 409


def test_release_single_order_restores_capacity_idempotent(client):
    rid = client.post("/reservations/batch", json={"containers": [
        {"name": "take", "cores": 2, "memory_mb": 2048, "node_id": 0}
    ]}).json()["containers"][0]["reservation_id"]

    cap = client.get("/capacity").json()["nodes"][0]
    assert cap["physical_cores_free"] == 2
    assert cap["memory_free_mb"] == 6144

    rel = client.post(f"/reservations/{rid}/release")
    assert rel.status_code == 200
    body = rel.json()
    assert body["status"] == "released" and body["changed"] is True

    cap = client.get("/capacity").json()["nodes"][0]
    assert cap["physical_cores_free"] == 4
    assert cap["memory_free_mb"] == 8192

    again = client.post(f"/reservations/{rid}/release").json()
    assert again["changed"] is False and again["status"] == "released"

    assert client.post("/reservations/rsv_nope/release").status_code == 404


def test_delete_method_aliases_release(client):
    rid = client.post("/reservations/batch", json={"containers": [
        {"cores": 1, "memory_mb": 256}]}).json()["containers"][0]["reservation_id"]
    resp = client.delete(f"/reservations/{rid}")
    assert resp.status_code == 200 and resp.json()["changed"] is True


def test_get_batch_and_batch_release(client):
    body = client.post("/reservations/batch", json={"containers": [
        {"name": "a", "cores": 1, "memory_mb": 256, "node_id": 1},
        {"name": "b", "cores": 2, "memory_mb": 512, "node_id": 1},
    ]}).json()
    bid = body["batch_id"]
    got = client.get(f"/batches/{bid}").json()
    assert len(got["reservations"]) == 2

    rel = client.post(f"/batches/{bid}/release").json()
    assert rel["released_count"] == 2
    cap = client.get("/capacity").json()["nodes"][1]
    assert cap["physical_cores_free"] == 4


def test_unknown_node_pin_409(client):
    resp = client.post("/reservations/batch", json={"containers": [
        {"cores": 1, "memory_mb": 256, "node_id": 3}]})
    assert resp.status_code == 409


def test_post_reservations_accepts_single_object_and_aliases(client):
    resp = client.post("/reservations", json={
        "name": "alias", "core_count": 2, "memory": 2048, "node": 0})
    assert resp.status_code == 201, resp.text
    c = resp.json()["containers"][0]
    assert c["cores"] == 2 and c["memory_mb"] == 2048 and c["node_id"] == 0


def test_post_reservations_accepts_bare_list_and_gb(client):
    resp = client.post("/reservations", json=[
        {"cores": 1, "memory_gb": 2, "node_id": 1},
    ])
    assert resp.status_code == 201, resp.text
    c = resp.json()["containers"][0]
    assert c["memory_mb"] == 2048


def test_post_reservations_bare_list_nine_rejected(client):
    resp = client.post("/reservations", json=[
        {"cores": 1, "memory_mb": 256} for _ in range(9)])
    assert resp.status_code == 422


def test_persistence_across_app_restart(db_path, topo_file):
    from app.main import create_app
    from fastapi.testclient import TestClient

    app1 = create_app(db_path=db_path, topology_file=topo_file,
                      topology_source="file")
    with TestClient(app1) as c1:
        rid = c1.post("/reservations/batch", json={"containers": [
            {"name": "durable", "cores": 2, "memory_mb": 2048,
             "node_id": 0}]}).json()["containers"][0]["reservation_id"]

    app2 = create_app(db_path=db_path, topology_file=topo_file,
                      topology_source="file")
    with TestClient(app2) as c2:
        got = c2.get(f"/reservations/{rid}")
        assert got.status_code == 200
        assert got.json()["logical_cpus"] == [0, 1, 8, 9]
        cap = c2.get("/capacity").json()["nodes"][0]
        assert cap["physical_cores_free"] == 2
        # Released state also persists and frees cores.
        assert c2.post(f"/reservations/{rid}/release").status_code == 200
        cap = c2.get("/capacity").json()["nodes"][0]
        assert cap["physical_cores_free"] == 4
