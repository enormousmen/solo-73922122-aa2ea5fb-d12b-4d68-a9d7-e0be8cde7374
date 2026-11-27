"""Pure batch placement logic.

Rules encoded here:

* every container asks for ``cores`` *whole physical cores* (all hyperthread
  siblings of each core are reserved together, enforced by the storage layer);
* all cores of one container AND its memory must come from the same NUMA node;
* already existing reservations are immutable background occupancy — the
  planner only consumes cores/memory that are free in the current snapshot;
* a batch is all-or-nothing: either a placement for **every** container is
  found or :class:`AllocationError` is raised.

With at most 8 containers and at most 4 nodes an exhaustive backtracking
search over node assignments is tiny (<= 4**8 leaves), so feasibility is
exact rather than greedy-best-effort.
"""

from __future__ import annotations

from dataclasses import dataclass, field


class AllocationError(Exception):
    """No whole-batch placement exists for the given capacity snapshot."""

    def __init__(self, message: str, *, nodes: list[dict] | None = None):
        super().__init__(message)
        self.message = message
        self.nodes = nodes or []


@dataclass(frozen=True)
class ContainerSpec:
    index: int
    cores: int
    memory_mb: int
    node_id: int | None = None  # optional hard pin
    name: str | None = None


@dataclass
class NodeFree:
    node_id: int
    core_pks: list[int] = field(default_factory=list)
    free_memory_mb: int = 0

    @property
    def free_cores(self) -> int:
        return len(self.core_pks)


@dataclass(frozen=True)
class Assignment:
    index: int
    node_id: int
    core_pks: tuple[int, ...]
    memory_mb: int


def plan_batch(containers: list[ContainerSpec],
               nodes: list[NodeFree]) -> list[Assignment]:
    """Return concrete core assignments for the whole batch or raise.

    ``nodes`` describes *currently free* resources at the effective instant.
    """
    if not containers:
        raise AllocationError("batch must contain at least one container")
    if len(containers) > 8:
        raise AllocationError("a batch may contain at most 8 containers")
    if not nodes:
        raise AllocationError("no NUMA nodes are loaded")

    nodes_by_id = {n.node_id: n for n in nodes}
    for c in containers:
        if c.cores < 1:
            raise AllocationError(f"container #{c.index + 1}: cores must be >= 1")
        if c.memory_mb < 1:
            raise AllocationError(f"container #{c.index + 1}: memory_mb must be >= 1")
        if c.node_id is not None and c.node_id not in nodes_by_id:
            raise AllocationError(
                f"container #{c.index + 1}: unknown node_id {c.node_id}")

    # Per-node consumption tentatively taken by earlier containers in the batch.
    used_cores = {n.node_id: 0 for n in nodes}
    used_mem = {n.node_id: 0 for n in nodes}
    choice: list[int] = []  # node_id per container index

    def candidates(c: ContainerSpec) -> list[int]:
        if c.node_id is not None:
            ids = [c.node_id]
        else:
            ids = sorted(nodes_by_id)  # deterministic low-node packing order
        out: list[int] = []
        for nid in ids:
            n = nodes_by_id[nid]
            if (n.free_cores - used_cores[nid] >= c.cores
                    and n.free_memory_mb - used_mem[nid] >= c.memory_mb):
                out.append(nid)
        return out

    def dfs(i: int) -> bool:
        if i == len(containers):
            return True
        c = containers[i]
        for nid in candidates(c):
            used_cores[nid] += c.cores
            used_mem[nid] += c.memory_mb
            choice.append(nid)
            if dfs(i + 1):
                return True
            choice.pop()
            used_cores[nid] -= c.cores
            used_mem[nid] -= c.memory_mb
        return False

    if not dfs(0):
        raise AllocationError(
            "insufficient NUMA-local capacity for the whole batch; "
            "no container was reserved",
            nodes=[_capacity_hint(n, used_cores, used_mem) for n in sorted(
                nodes, key=lambda x: x.node_id)],
        )

    # Concretize physical-core picks now that a feasible node vector exists.
    remaining_pks = {nid: list(n.core_pks) for nid, n in nodes_by_id.items()}
    assignments: list[Assignment] = []
    for c, nid in zip(containers, choice):
        pks = tuple(remaining_pks[nid][:c.cores])
        remaining_pks[nid] = remaining_pks[nid][c.cores:]
        if len(pks) != c.cores:  # defensive; DFS counted exactly this
            raise AllocationError("internal error: core pick mismatch")
        assignments.append(Assignment(
            index=c.index, node_id=nid, core_pks=pks, memory_mb=c.memory_mb))
    return assignments


def _capacity_hint(n: NodeFree, used_cores: dict[int, int],
                   used_mem: dict[int, int]) -> dict:
    return {
        "node_id": n.node_id,
        "free_cores_at_request": n.free_cores,
        "free_memory_mb_at_request": n.free_memory_mb,
    }
