"""NUMA topology loading and validation.

The service needs, for at most ``MAX_NODES`` NUMA nodes:

* total local memory capacity (MiB);
* every physical core together with the list of logical CPUs (hyperthreads)
  that belong to it.

The canonical source is a topology JSON file (see ``topology/topology.json``).
A best-effort sysfs detector is also available for real hosts.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

MAX_NODES = 4


class TopologyError(ValueError):
    """Raised when the supplied topology is missing or invalid."""


@dataclass(frozen=True)
class CoreTopology:
    physical_core_id: int
    logical_cpus: tuple[int, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "physical_core_id": self.physical_core_id,
            "logical_cpus": list(self.logical_cpus),
        }


@dataclass(frozen=True)
class NodeTopology:
    node_id: int
    memory_total_mb: int
    cores: tuple[CoreTopology, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "memory_total_mb": self.memory_total_mb,
            "physical_cores": len(self.cores),
            "logical_cpus": sum(len(c.logical_cpus) for c in self.cores),
            "cores": [c.to_dict() for c in self.cores],
        }


@dataclass(frozen=True)
class Topology:
    nodes: tuple[NodeTopology, ...]
    source: str = "file"

    def node(self, node_id: int) -> NodeTopology:
        for n in self.nodes:
            if n.node_id == node_id:
                return n
        raise KeyError(node_id)

    def to_dict(self) -> dict[str, Any]:
        return {"source": self.source, "node_count": len(self.nodes),
                "max_nodes": MAX_NODES, "nodes": [n.to_dict() for n in self.nodes]}


def _parse_cpulist(text: str) -> tuple[int, ...]:
    """Parse a kernel cpulist like ``0-7,16-23`` into a sorted tuple."""
    cpus: set[int] = set()
    for part in text.strip().split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo_s, hi_s = part.split("-", 1)
            lo, hi = int(lo_s), int(hi_s)
            if hi < lo:
                raise TopologyError(f"invalid cpulist range {part!r}")
            cpus.update(range(lo, hi + 1))
        else:
            cpus.add(int(part))
    return tuple(sorted(cpus))


def validate_topology(nodes: Iterable[NodeTopology | dict[str, Any]],
                      *, source: str = "file") -> Topology:
    """Validate raw node definitions and return an immutable Topology."""
    parsed: list[NodeTopology] = []
    for raw in nodes:
        if isinstance(raw, NodeTopology):
            parsed.append(raw)
            continue
        if not isinstance(raw, dict):
            raise TopologyError("each node must be an object")
        try:
            node_id = int(raw["node_id"])
            memory_mb = int(raw["memory_total_mb"])
            raw_cores = raw.get("cores", [])
        except (KeyError, TypeError, ValueError) as exc:
            raise TopologyError(f"invalid node entry: {exc}") from exc
        if node_id < 0:
            raise TopologyError("node_id must be non-negative")
        if memory_mb <= 0:
            raise TopologyError(f"node {node_id}: memory_total_mb must be > 0")
        cores: list[CoreTopology] = []
        seen_core_ids: set[int] = set()
        for c in raw_cores:
            try:
                core_id = int(c["physical_core_id"])
                cpus = tuple(sorted(int(x) for x in c["logical_cpus"]))
            except (KeyError, TypeError, ValueError) as exc:
                raise TopologyError(
                    f"node {node_id}: invalid core entry {c!r}: {exc}") from exc
            if core_id in seen_core_ids:
                raise TopologyError(
                    f"node {node_id}: duplicate physical_core_id {core_id}")
            seen_core_ids.add(core_id)
            if not cpus:
                raise TopologyError(
                    f"node {node_id} core {core_id}: logical_cpus must not be empty")
            if len(set(cpus)) != len(cpus):
                raise TopologyError(
                    f"node {node_id} core {core_id}: duplicate logical CPUs")
            if any(x < 0 for x in cpus):
                raise TopologyError(
                    f"node {node_id} core {core_id}: negative logical CPU id")
            cores.append(CoreTopology(core_id, cpus))
        if not cores:
            raise TopologyError(f"node {node_id}: at least one physical core required")
        parsed.append(NodeTopology(node_id, memory_mb, tuple(cores)))

    if not parsed:
        raise TopologyError("topology contains no NUMA nodes")
    if len(parsed) > MAX_NODES:
        raise TopologyError(
            f"topology has {len(parsed)} nodes, at most {MAX_NODES} are supported")

    node_ids = [n.node_id for n in parsed]
    if len(set(node_ids)) != len(node_ids):
        raise TopologyError(f"duplicate node_id in topology: {node_ids}")

    # A logical CPU (hyperthread) belongs to exactly one physical core globally.
    cpu_owner: dict[int, tuple[int, int]] = {}
    for n in parsed:
        for c in n.cores:
            for cpu in c.logical_cpus:
                if cpu in cpu_owner:
                    owner_n, owner_c = cpu_owner[cpu]
                    raise TopologyError(
                        f"logical CPU {cpu} listed twice "
                        f"(node {owner_n} core {owner_c} and node {n.node_id} "
                        f"core {c.physical_core_id})")
                cpu_owner[cpu] = (n.node_id, c.physical_core_id)

    parsed.sort(key=lambda n: n.node_id)
    return Topology(tuple(parsed), source=source)


def load_topology_file(path: str | Path) -> Topology:
    p = Path(path)
    if not p.is_file():
        raise TopologyError(f"topology file not found: {p}")
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise TopologyError(f"topology file {p} is not valid JSON: {exc}") from exc
    if not isinstance(data, dict) or "nodes" not in data:
        raise TopologyError(f"topology file {p} must contain a 'nodes' array")
    return validate_topology(data["nodes"], source=f"file:{p}")


_NODE_RE = re.compile(r"node(\d+)$")


def detect_sysfs_topology(sysfs_root: str | Path = "/sys",
                          max_nodes: int = MAX_NODES) -> Topology:
    """Build topology from a Linux sysfs tree (best effort).

    ``sysfs_root`` is injectable so the parser can be unit-tested against a
    fixture tree.  Hyperthread siblings are grouped via
    ``cpuN/topology/thread_siblings_list``.
    """
    root = Path(sysfs_root)
    node_dir = root / "devices" / "system" / "node"
    if not node_dir.is_dir():
        raise TopologyError(f"sysfs NUMA directory not found: {node_dir}")

    node_ids: list[int] = []
    for child in node_dir.iterdir():
        m = _NODE_RE.search(child.name)
        if m and child.is_dir():
            node_ids.append(int(m.group(1)))
    node_ids.sort()
    if not node_ids:
        raise TopologyError(f"no NUMA nodes under {node_dir}")
    if len(node_ids) > max_nodes:
        node_ids = node_ids[:max_nodes]

    nodes: list[dict[str, Any]] = []
    for node_id in node_ids:
        ndir = node_dir / f"node{node_id}"
        mem_kb: int | None = None
        meminfo = ndir / "meminfo"
        if meminfo.is_file():
            for line in meminfo.read_text().splitlines():
                if line.startswith(f"Node {node_id} MemTotal:"):
                    mem_kb = int(line.split()[3])
                    break
        if mem_kb is None:
            raise TopologyError(f"cannot read MemTotal from {meminfo}")
        memory_mb = max(1, mem_kb // 1024)

        cpulist_file = ndir / "cpulist"
        if cpulist_file.is_file():
            node_cpus = set(_parse_cpulist(cpulist_file.read_text()))
        else:
            node_cpus = None

        # Group logical CPUs by identical thread_siblings_list.
        sibling_groups: dict[tuple[int, ...], int] = {}
        cpu_root = root / "devices" / "system" / "cpu"
        core_seq = 0
        if node_cpus is None:
            raise TopologyError(f"cannot determine CPUs for node {node_id}")
        for cpu in sorted(node_cpus):
            sib_file = cpu_root / f"cpu{cpu}" / "topology" / "thread_siblings_list"
            if sib_file.is_file():
                siblings = _parse_cpulist(sib_file.read_text())
            else:
                siblings = (cpu,)
            if siblings not in sibling_groups:
                sibling_groups[siblings] = core_seq
                core_seq += 1
        cores = [
            {"physical_core_id": idx, "logical_cpus": list(siblings)}
            for siblings, idx in sorted(sibling_groups.items(), key=lambda kv: kv[1])
        ]
        nodes.append({
            "node_id": node_id,
            "memory_total_mb": memory_mb,
            "cores": cores,
        })

    return validate_topology(nodes, source=f"sysfs:{root}")


def load_topology(*, source: str = "file", file_path: str | Path | None = None,
                  sysfs_root: str | Path = "/sys") -> Topology:
    """Load topology according to ``source``: file | sysfs | auto."""
    if source == "file":
        if file_path is None:
            raise TopologyError("TOPOLOGY_FILE must be set for source=file")
        return load_topology_file(file_path)
    if source == "sysfs":
        return detect_sysfs_topology(sysfs_root)
    if source == "auto":
        if file_path is not None and Path(file_path).is_file():
            return load_topology_file(file_path)
        return detect_sysfs_topology(sysfs_root)
    raise TopologyError(f"unknown topology source {source!r}")
