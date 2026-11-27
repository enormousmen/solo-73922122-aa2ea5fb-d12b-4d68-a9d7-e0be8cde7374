"""Unit tests for topology validation, sysfs parser and batch planner."""

from __future__ import annotations

import json

import pytest

from app.allocator import AllocationError, ContainerSpec, NodeFree, plan_batch
from app.topology import (
    TopologyError,
    detect_sysfs_topology,
    load_topology_file,
    validate_topology,
)


def test_shipped_topology_file_is_valid():
    topo = load_topology_file("topology/topology.json")
    assert 1 <= len(topo.nodes) <= 4
    all_cpus = [
        c for n in topo.nodes for core in n.cores for c in core.logical_cpus
    ]
    assert len(all_cpus) == len(set(all_cpus))
    for n in topo.nodes:
        assert n.memory_total_mb > 0
        assert n.cores


def test_reject_more_than_four_nodes():
    nodes = [
        {"node_id": i, "memory_total_mb": 1024,
         "cores": [{"physical_core_id": 0, "logical_cpus": [i]}]}
        for i in range(5)
    ]
    with pytest.raises(TopologyError, match="at most 4"):
        validate_topology(nodes)


def test_reject_logical_cpu_listed_twice():
    nodes = [
        {"node_id": 0, "memory_total_mb": 1024, "cores": [
            {"physical_core_id": 0, "logical_cpus": [0, 1]},
            {"physical_core_id": 1, "logical_cpus": [2]},
        ]},
        {"node_id": 1, "memory_total_mb": 1024, "cores": [
            {"physical_core_id": 2, "logical_cpus": [1, 3]},
        ]},
    ]
    with pytest.raises(TopologyError, match="logical CPU 1 listed twice"):
        validate_topology(nodes)


def test_sysfs_parser_on_fake_tree(tmp_path):
    node_dir = tmp_path / "devices" / "system" / "node"
    node0 = node_dir / "node0"
    node0.mkdir(parents=True)
    (node0 / "meminfo").write_text(
        "Node 0 MemTotal:       8388608 kB\nNode 0 MemFree: 1 kB\n")
    (node0 / "cpulist").write_text("0-1\n")
    cpu_root = tmp_path / "devices" / "system" / "cpu"
    for cpu, siblings in {0: "0-1", 1: "0-1"}.items():
        d = cpu_root / f"cpu{cpu}" / "topology"
        d.mkdir(parents=True)
        (d / "thread_siblings_list").write_text(siblings + "\n")

    topo = detect_sysfs_topology(tmp_path)
    assert len(topo.nodes) == 1
    n0 = topo.nodes[0]
    assert n0.memory_total_mb == 8192  # 8388608 kB // 1024
    assert len(n0.cores) == 1
    assert n0.cores[0].logical_cpus == (0, 1)


def _nodes():
    return [
        NodeFree(node_id=0, core_pks=[1, 2, 3, 4], free_memory_mb=4096),
        NodeFree(node_id=1, core_pks=[5, 6, 7, 8], free_memory_mb=8192),
    ]


def test_plan_packs_and_picks_concrete_cores():
    batch = [
        ContainerSpec(0, 2, 2048),
        ContainerSpec(1, 1, 1024),
    ]
    plan = plan_batch(batch, _nodes())
    assert [a.node_id for a in plan] == [0, 0]  # low-node packing fits
    assert plan[0].core_pks == (1, 2)
    assert plan[1].core_pks == (3,)


def test_plan_spreads_when_first_node_full():
    batch = [ContainerSpec(i, 3 if i == 0 else 2, 1024) for i in range(2)]
    plan = plan_batch(batch, _nodes())
    assert plan[0].node_id == 0 and len(plan[0].core_pks) == 3
    assert plan[1].node_id == 1 and len(plan[1].core_pks) == 2


def test_plan_all_or_nothing_when_no_feasible_assignment():
    # 3 containers x 2 cores: node0 has 4, node1 has 4 -> total 8 but each
    # container needs same-node 2 cores, feasible. Make memory impossible.
    batch = [ContainerSpec(i, 1, 9000) for i in range(2)]
    with pytest.raises(AllocationError):
        plan_batch(batch, _nodes())


def test_plan_exact_feasibility_search():
    # Container A needs 3 cores and lots of mem (only node1 has mem),
    # container B needs 3 cores (node0 has 4). Greedy that grabbed node1
    # for B would fail; DFS must find B->node0, A->node1.
    nodes = [
        NodeFree(0, [1, 2, 3, 4], free_memory_mb=1024),
        NodeFree(1, [5, 6, 7, 8], free_memory_mb=8192),
    ]
    batch = [
        ContainerSpec(0, 3, 4096),  # memory forces node1
        ContainerSpec(1, 3, 512),
    ]
    plan = plan_batch(batch, nodes)
    by_index = {a.index: a.node_id for a in plan}
    assert by_index == {0: 1, 1: 0}


def test_plan_rejects_batch_over_eight():
    with pytest.raises(AllocationError, match="at most 8"):
        plan_batch([ContainerSpec(i, 1, 1) for i in range(9)], _nodes())
