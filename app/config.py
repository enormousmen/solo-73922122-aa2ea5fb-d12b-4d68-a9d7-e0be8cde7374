"""Runtime configuration from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Settings:
    db_path: str
    topology_source: str
    topology_file: str
    sysfs_root: str

    @staticmethod
    def from_env() -> "Settings":
        return Settings(
            db_path=os.getenv("DB_PATH", str(PROJECT_ROOT / "data" / "numa.db")),
            topology_source=os.getenv("TOPOLOGY_SOURCE", "file").lower(),
            topology_file=os.getenv(
                "TOPOLOGY_FILE", str(PROJECT_ROOT / "topology" / "topology.json")
            ),
            sysfs_root=os.getenv("SYSFS_ROOT", "/sys"),
        )
