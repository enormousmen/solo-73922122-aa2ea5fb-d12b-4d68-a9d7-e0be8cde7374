"""FastAPI application: NUMA-local whole-core + memory reservation API."""

from __future__ import annotations

from typing import Any

from fastapi import Body, FastAPI, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from .allocator import AllocationError
from .config import Settings
from .schemas import (
    BatchReservationRequest,
    CoreSwapRequest,
    StatusFilter,
    SwapReportRequest,
    normalize_batch_payload,
)
from .service import (
    NotFoundError,
    ReservationService,
    ServiceBusyError,
    SwapConflictError,
    SwapValidationError,
)
from .topology import load_topology


def create_app(db_path: str | None = None,
               topology_file: str | None = None,
               topology_source: str | None = None,
               sysfs_root: str | None = None) -> FastAPI:
    settings = Settings.from_env()
    db_path = db_path or settings.db_path
    topology_source = topology_source or settings.topology_source
    topology_file = topology_file or settings.topology_file
    sysfs_root = sysfs_root or settings.sysfs_root

    # Fail fast at startup if the topology definition is broken.
    topology = load_topology(
        source=topology_source,
        file_path=topology_file,
        sysfs_root=sysfs_root,
    )
    service = ReservationService(db_path, topology)

    app = FastAPI(
        title="NUMA Whole-Core Reservation API",
        version="1.0.0",
        description=(
            "Reserve whole physical cores (all SMT threads exclusive) and "
            "node-local memory for low-latency containers. A batch of up to "
            "8 containers is placed atomically: all fit on same-node "
            "core+memory pairs, or the whole batch is rejected."
        ),
    )
    app.add_middleware(
        CORSMiddleware, allow_origins=["*"], allow_methods=["*"],
        allow_headers=["*"],
    )
    app.state.service = service
    app.state.topology = topology

    # ---------- error mapping ----------

    @app.exception_handler(AllocationError)
    async def allocation_error_handler(_: Request, exc: AllocationError):
        return JSONResponse(
            status_code=409,
            content={
                "detail": {
                    "error": "insufficient_capacity",
                    "message": exc.message,
                    "node_margin_at_attempt": exc.nodes,
                    "hint": "whole batch rejected; existing reservations unchanged",
                }
            },
        )

    @app.exception_handler(NotFoundError)
    async def not_found_handler(_: Request, exc: NotFoundError):
        return JSONResponse(status_code=404, content={"detail": str(exc)})

    @app.exception_handler(ServiceBusyError)
    async def busy_handler(_: Request, exc: ServiceBusyError):
        return JSONResponse(
            status_code=503,
            content={"detail": str(exc), "hint": "retry the request"},
            headers={"Retry-After": "1"},
        )

    @app.exception_handler(SwapValidationError)
    async def swap_validation_handler(_: Request, exc: SwapValidationError):
        return JSONResponse(
            status_code=422,
            content={"detail": {
                "error": exc.code,
                "message": exc.message,
                **exc.extra,
            }},
        )

    @app.exception_handler(SwapConflictError)
    async def swap_conflict_handler(_: Request, exc: SwapConflictError):
        return JSONResponse(
            status_code=409,
            content={"detail": {
                "error": exc.code,
                "message": exc.message,
                **exc.extra,
            }},
        )

    # ---------- meta / topology / capacity ----------

    @app.get("/", tags=["meta"])
    def root():
        return {
            "service": "numa-whole-core-reservation-api",
            "version": "1.0.0",
            "docs": "/docs",
            "endpoints": {
                "health": "GET /health",
                "topology": "GET /topology",
                "capacity": "GET /capacity",
                "reserve_batch": "POST /reservations/batch",
                "list_reservations": "GET /reservations?status=active",
                "get_reservation": "GET /reservations/{reservation_id}",
                "release_reservation": "POST /reservations/{reservation_id}/release",
                "get_batch": "GET /batches/{batch_id}",
                "release_batch": "POST /batches/{batch_id}/release",
                "create_core_swap":
                    "POST /reservations/{reservation_id}/core-swaps",
                "report_core_swap":
                    "POST /reservations/{reservation_id}/core-swaps/{operation_id}/report",
                "get_core_swap":
                    "GET /reservations/{reservation_id}/core-swaps/{operation_id}",
                "list_core_swaps": "GET /core-swaps",
            },
        }

    @app.get("/health", tags=["meta"])
    def health():
        service.health_check()
        return {"status": "ok"}

    @app.get("/topology", tags=["topology"])
    def get_topology():
        return topology.to_dict()

    @app.get("/capacity", tags=["topology"])
    def get_capacity():
        return service.capacity_status()

    @app.get("/nodes", tags=["topology"], include_in_schema=False)
    def get_nodes_alias():
        # Convenience alias for /capacity.
        return service.capacity_status()

    # ---------- reservations ----------

    @app.post("/reservations/batch", status_code=201, tags=["reservations"])
    def reserve_batch(payload: BatchReservationRequest):
        containers = [c.model_dump() for c in payload.containers]
        return service.create_batch(containers)

    @app.post("/reservations", status_code=201, tags=["reservations"])
    def reserve_flexible(payload: Any = Body(
        ...,
        examples=[
            {"containers": [
                {"name": "web", "cores": 2, "memory_mb": 4096, "node_id": 0}]}
        ],
    )):
        """REST-style alias accepting {"containers":[...]}, a bare list,
        or a single container object."""
        try:
            batch = normalize_batch_payload(payload)
        except ValidationError as exc:
            return JSONResponse(status_code=422,
                                content={"detail": exc.errors()})
        except ValueError as exc:
            return JSONResponse(status_code=422,
                                content={"detail": str(exc)})
        containers = [c.model_dump() for c in batch.containers]
        return service.create_batch(containers)

    @app.get("/reservations", tags=["reservations"])
    def list_reservations(
        status: StatusFilter = Query(
            default="active",
            description="active (default), released, or all"),
    ):
        return service.list_reservations(status)

    @app.get("/reservations/{reservation_id}", tags=["reservations"])
    def get_reservation(reservation_id: str):
        return service.get_reservation(reservation_id)

    @app.post("/reservations/{reservation_id}/release", tags=["reservations"])
    def release_reservation(reservation_id: str):
        return service.release_reservation(reservation_id)

    @app.delete("/reservations/{reservation_id}", tags=["reservations"])
    def delete_reservation(reservation_id: str):
        # DELETE behaves exactly like the release action (idempotent).
        return service.release_reservation(reservation_id)

    @app.get("/batches/{batch_id}", tags=["batches"])
    def get_batch(batch_id: str):
        return service.get_batch(batch_id)

    @app.post("/batches/{batch_id}/release", tags=["batches"])
    def release_batch(batch_id: str):
        return service.release_batch(batch_id)

    # ---------- whole-core swap ----------

    @app.post(
        "/reservations/{reservation_id}/core-swaps",
        status_code=201, tags=["core-swaps"],
    )
    def create_core_swap(reservation_id: str, payload: CoreSwapRequest):
        return service.create_core_swap(
            reservation_id=reservation_id,
            operation_id=payload.operation_id,
            old_physical_core_id=payload.old_physical_core_id,
            new_physical_core_id=payload.new_physical_core_id,
        )

    @app.post(
        "/reservations/{reservation_id}/core-swaps/{operation_id}/report",
        tags=["core-swaps"],
    )
    def report_core_swap(reservation_id: str, operation_id: str,
                         payload: SwapReportRequest):
        return service.report_core_swap(
            reservation_id=reservation_id,
            operation_id=operation_id,
            effective_cpuset=payload.effective_cpuset,
        )

    @app.get(
        "/reservations/{reservation_id}/core-swaps/{operation_id}",
        tags=["core-swaps"],
    )
    def get_core_swap(reservation_id: str, operation_id: str):
        return service.get_core_swap(reservation_id, operation_id)

    @app.get("/core-swaps", tags=["core-swaps"])
    def list_core_swaps(
        reservation_id: str | None = Query(default=None),
        status: str | None = Query(
            default=None, pattern="^(pending|confirmed|reverted)$"),
    ):
        return service.list_core_swaps(reservation_id, status)

    return app


# Used by `uvicorn app.main:app`.
app = create_app()
