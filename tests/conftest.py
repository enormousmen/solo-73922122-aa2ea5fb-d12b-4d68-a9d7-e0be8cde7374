"""Shared pytest fixtures.

The test topology is small but mirrors the shipped shape:
2 NUMA nodes x 4 physical cores x 2 hyperthreads = 16 logical CPUs,
8192 MiB per node.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

TOPOLOGY = {
    "nodes": [
        {
            "node_id": 0,
            "memory_total_mb": 8192,
            "cores": [
                {"physical_core_id": 0, "logical_cpus": [0, 8]},
                {"physical_core_id": 1, "logical_cpus": [1, 9]},
                {"physical_core_id": 2, "logical_cpus": [2, 10]},
                {"physical_core_id": 3, "logical_cpus": [3, 11]},
            ],
        },
        {
            "node_id": 1,
            "memory_total_mb": 8192,
            "cores": [
                {"physical_core_id": 4, "logical_cpus": [4, 12]},
                {"physical_core_id": 5, "logical_cpus": [5, 13]},
                {"physical_core_id": 6, "logical_cpus": [6, 14]},
                {"physical_core_id": 7, "logical_cpus": [7, 15]},
            ],
        },
    ]
}


@pytest.fixture
def topo_file(tmp_path: Path) -> str:
    p = tmp_path / "topology.json"
    p.write_text(json.dumps(TOPOLOGY), encoding="utf-8")
    return str(p)


@pytest.fixture
def db_path(tmp_path: Path) -> str:
    return str(tmp_path / "numa_test.db")


@pytest.fixture
def app(db_path: str, topo_file: str):
    from app.main import create_app

    return create_app(
        db_path=db_path,
        topology_file=topo_file,
        topology_source="file",
    )


@pytest.fixture
def client(app):
    from fastapi.testclient import TestClient

    with TestClient(app) as c:
        yield c


@pytest.fixture
def service(app):
    return app.state.service
