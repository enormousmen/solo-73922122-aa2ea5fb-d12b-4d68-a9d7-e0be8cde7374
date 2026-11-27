"""Request/response schemas."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

MAX_BATCH = 8

_CORE_KEYS = ("cores", "core_count", "num_cores", "cpu_cores", "physical_cores")
_MEM_MB_KEYS = ("memory_mb", "mem_mb", "memory_size_mb", "memory")
_MEM_GB_KEYS = ("memory_gb", "mem_gb")


def _first(d: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for k in keys:
        if k in d and d[k] is not None:
            return d[k]
    return None


class ContainerRequest(BaseModel):
    # Names are optional; the API generates stable-ish defaults.
    name: str | None = Field(default=None, max_length=128,
                             description="Operator-chosen container name/label")
    cores: int = Field(ge=1, le=512,
                       description="Number of whole physical cores (all SMT "
                                   "threads included) for this container")
    memory_mb: int = Field(ge=1, le=1024 * 1024,
                           description="Local NUMA memory requirement in MiB")
    node_id: int | None = Field(
        default=None, ge=0, le=3,
        description="Optional hard pin to a NUMA node (0..3). When omitted "
                    "the scheduler chooses a node that fits cores+memory.")

    @model_validator(mode="before")
    @classmethod
    def _accept_common_aliases(cls, data: Any) -> Any:
        """Accept friendly aliases such as core_count / memory (MiB) / memory_gb."""
        if not isinstance(data, dict):
            return data
        out = dict(data)

        if "cores" not in out:
            val = _first(data, _CORE_KEYS[1:])
            if val is not None:
                # physical_cores may arrive as a count; a list means "pick
                # these exact cores", which this API does not support on input.
                if isinstance(val, (list, tuple)):
                    raise ValueError(
                        "physical core lists are assigned by the scheduler; "
                        "send a core count via 'cores'")
                out["cores"] = val

        if "memory_mb" not in out:
            mb = _first(data, _MEM_MB_KEYS[1:])
            gb = _first(data, _MEM_GB_KEYS)
            if mb is not None:
                out["memory_mb"] = mb
            elif gb is not None:
                out["memory_mb"] = int(gb) * 1024

        # node aliases
        if "node_id" not in out:
            for k in ("node", "numa_node", "memory_node"):
                if data.get(k) is not None:
                    out["node_id"] = data[k]
                    break
        return out


class BatchReservationRequest(BaseModel):
    containers: list[ContainerRequest] = Field(
        min_length=1, max_length=MAX_BATCH,
        description="1..8 containers; reserved atomically as one batch")


StatusFilter = Literal["active", "released", "all"]

# ---------------------------------------------------------------------------
# Whole-core swap (re-bind one physical core of an active reservation)
# ---------------------------------------------------------------------------

_SWAP_OP_KEYS = ("operation_id", "op_id", "operation", "op", "ticket_id")
_OLD_CORE_KEYS = ("old_physical_core_id", "old_core_id", "old_core", "from_core")
_NEW_CORE_KEYS = ("new_physical_core_id", "new_core_id", "new_core", "to_core")
_CPUSET_KEYS = ("effective_cpuset", "cpuset", "effective_cpus",
                "final_cpuset", "reported_cpuset")


def _first(d: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for k in keys:
        if k in d and d[k] is not None:
            return d[k]
    return None


class CoreSwapRequest(BaseModel):
    """Operator request to replace one whole core on an active reservation."""

    operation_id: str = Field(
        min_length=1, max_length=64,
        description="Operator-chosen idempotency key for this swap operation")
    old_physical_core_id: int = Field(
        ge=0, description="Physical core currently bound to the reservation")
    new_physical_core_id: int = Field(
        ge=0, description="Free whole core on the SAME NUMA node to take instead")

    @model_validator(mode="before")
    @classmethod
    def _accept_common_aliases(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        out = dict(data)
        if "operation_id" not in out:
            val = _first(data, _SWAP_OP_KEYS[1:])
            if val is not None:
                out["operation_id"] = val
        if "old_physical_core_id" not in out:
            val = _first(data, _OLD_CORE_KEYS[1:])
            if val is not None:
                out["old_physical_core_id"] = val
        if "new_physical_core_id" not in out:
            val = _first(data, _NEW_CORE_KEYS[1:])
            if val is not None:
                out["new_physical_core_id"] = val
        return out

    @model_validator(mode="after")
    def _cores_must_differ(self) -> "CoreSwapRequest":
        if self.old_physical_core_id == self.new_physical_core_id:
            raise ValueError(
                "new_physical_core_id must differ from old_physical_core_id")
        return self


class SwapReportRequest(BaseModel):
    """Runner report of the cpuset that actually took effect for the container."""

    effective_cpuset: str = Field(
        min_length=1, max_length=256,
        description="Final effective complete cpuset, kernel syntax "
                    "(e.g. '0,2,16,18' or '0-1,16-17') or a comma-separated "
                    "list of logical CPU ids")

    @model_validator(mode="before")
    @classmethod
    def _accept_common_aliases(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        out = dict(data)
        if "effective_cpuset" not in out:
            val = _first(data, _CPUSET_KEYS[1:])
            if val is not None:
                out["effective_cpuset"] = val
        return out


def normalize_batch_payload(payload: Any) -> BatchReservationRequest:
    """Accept {"containers": [...]}, a bare list, or one container object."""
    if isinstance(payload, BatchReservationRequest):
        return payload
    if isinstance(payload, list):
        raw = {"containers": payload}
    elif isinstance(payload, dict):
        if "containers" in payload:
            raw = {"containers": payload["containers"]}
        elif "items" in payload:  # one more harmless wrapper alias
            raw = {"containers": payload["items"]}
        else:
            raw = {"containers": [payload]}
    else:
        raise ValueError("request body must be a container object, list, "
                         "or {'containers': [...]}")
    return BatchReservationRequest.model_validate(raw)
