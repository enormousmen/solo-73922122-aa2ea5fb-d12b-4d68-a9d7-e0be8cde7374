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
