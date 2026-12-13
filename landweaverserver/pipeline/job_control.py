from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
import time
from typing import Optional, Tuple

from landweaverserver.common.keys import SourceKey, RequiredResources
from landweaverserver.render.render_config import RenderConfig
from rasterio.windows import Window


class ManifestStatus(StrEnum):
    """Initialization status of a job manifest, not pipeline execution state."""

    FAILED = "FAILED"
    READY = "READY"


@dataclass(slots=True)
class JobManifest:
    """Render job description populated exclusively by JobResolver.

    Unresolved fields are unavailable until ``manifest_status`` is READY.
    Failure details remain in the existing exception-handling mechanism.
    """

    job_id: str
    request_id: str
    manifest_status: ManifestStatus = ManifestStatus.FAILED
    render_cfg: "RenderConfig | None" = None
    resources: "RequiredResources | None" = None

    reuse_output: bool | None = None
    final_out_path: Path | None = None
    temp_out_path: Path | None = None

    profile: dict | None = None
    region_id: str | None = None
    envelope: Optional[Window] = None
    write_offset: Tuple[int, int] | None = None
    render_params: Tuple[float, float, float] | None = None
    source_metadata: dict[SourceKey, dict[str, int]] | None = None
    trace_pixel: tuple[int, int] | None = None
    pixel_trace_path: Path | None = None


@dataclass(slots=True)
class JobControl:
    """Tracks runtime progress. Paths are delegated to the manifest."""
    manifest: Optional[JobManifest] = None
    total_tiles: int = 0
    tiles_written: int = 0
    start_time: float = field(default_factory=time.perf_counter)  # Record start instantly

    def clear_job(self):
        """Put the pipeline in an IDLE state."""
        self.manifest = None
        self.total_tiles = 0
        self.tiles_written = 0
        self.start_time = 0.0

    @property
    def busy(self) -> bool:
        return self.manifest is not None

    @property
    def job_id(self) -> str:
        return self.manifest.job_id if self.manifest else "-1"

    @property
    def temp_out_path(self) -> Optional[Path]:
        return self.manifest.temp_out_path if self.manifest else None

    @property
    def final_out_path(self) -> Optional[Path]:
        return self.manifest.final_out_path if self.manifest else None

    def mark_tile_written(self) -> bool:
        self.tiles_written += 1
        return self.tiles_written >= self.total_tiles

    @property
    def elapsed(self) -> float:
        """Return elapsed seconds since job start."""
        if self.start_time == 0:
            return 0.0
        return time.perf_counter() - self.start_time
