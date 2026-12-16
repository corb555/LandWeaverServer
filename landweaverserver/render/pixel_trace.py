"""Collect actual RGB neighborhoods for one render tile."""

from dataclasses import dataclass, field
import json
import math
from pathlib import Path

from affine import AffineError
import numpy as np
from rasterio.errors import RasterioError
from rasterio.io import DatasetReader
from rasterio.warp import transform
from rasterio.windows import Window

from landweaverserver.common.errors import JobError

NEIGHBOR_RADIUS = 1
TRACE_FILENAME = "pixel_trace.json"
NEUTRAL_FACTORS = {"blend_overlay": 0.0, "alpha_over": 0.0,
                   "blend_buffers": 0.0, "multiply": 1.0, "protected_multiply": 1.0}
FACTOR_OPERATIONS = frozenset(NEUTRAL_FACTORS) | {
    "blend_surfaces", "gradient_fill", "specular_highlights"}


def resolve_trace_pixel(
        target: dict, anchor: DatasetReader, envelope: Window | None,
) -> tuple[int, int]:
    """Resolve a validated geographic target to a global anchor pixel.

    Args:
        target: WGS84 latitude and longitude from the validated request.
        anchor: Authoritative anchor raster dataset.
        envelope: Requested preview window, or None for the full raster.

    Returns:
        Zero-based column and row in the full anchor grid.

    Raises:
        ValueError: If the target cannot be projected or is outside the render.
    """
    if anchor.crs is None:
        raise ValueError("Pixel Trace requires an anchor raster CRS.")
    try:
        xs, ys = transform("EPSG:4326", anchor.crs,
                           [target["longitude"]], [target["latitude"]])
        col, row = (~anchor.transform) * (xs[0], ys[0])
    except (RasterioError, ValueError, ArithmeticError, AffineError) as exc:
        raise ValueError(f"Cannot project Pixel Trace target: {exc}") from exc
    if not (math.isfinite(col) and math.isfinite(row)):
        raise ValueError("Pixel Trace target cannot be projected to a finite pixel.")
    pixel = (math.floor(col), math.floor(row))
    window = envelope if envelope is not None else Window(0, 0, anchor.width, anchor.height)
    if not contains_pixel(window, pixel):
        raise ValueError("Pixel Trace target is outside the requested render extent.")
    return pixel


def contains_pixel(window: Window, pixel: tuple[int, int]) -> bool:
    """Check half-open window bounds so each pixel has exactly one owner."""
    col, row = pixel
    return (window.col_off <= col < window.col_off + window.width
            and window.row_off <= row < window.row_off + window.height)


@dataclass(slots=True)
class PixelTrace:
    """Capture nine samples at most per RGB array, without retaining array views.

    Args:
        pixel: Global column and row of the target.
        window: Owning tile's interior window in the same grid.
        path: Diagnostic output path resolved during job preparation.
    """

    pixel: tuple[int, int]
    window: Window
    path: Path
    surfaces: dict = field(default_factory=dict, init=False)
    pipeline: list = field(default_factory=list, init=False)

    def __post_init__(self):
        if not contains_pixel(self.window, self.pixel):
            raise ValueError("Pixel Trace target must belong to its tile.")

    def sample(self, rgb: np.ndarray) -> list:
        """Extract a 3×3 HWC RGB neighborhood, retaining processing precision.

        Unavailable or non-finite samples are represented by None. Sampling is
        restricted to the tile interior even if the array has extra padding.
        """
        if rgb.ndim != 3 or rgb.shape[2] != 3:
            raise ValueError(f"Pixel Trace requires HWC RGB; got {rgb.shape}.")
        col = self.pixel[0] - int(self.window.col_off)
        row = self.pixel[1] - int(self.window.row_off)
        height, width = int(self.window.height), int(self.window.width)
        if rgb.shape[0] < height or rgb.shape[1] < width:
            raise ValueError("Pixel Trace RGB array is smaller than the tile interior.")

        def read(y: int, x: int):
            if not (0 <= y < height and 0 <= x < width):
                return None
            values = rgb[y, x]
            return values.tolist() if np.isfinite(values).all() else None

        offsets = range(-NEIGHBOR_RADIUS, NEIGHBOR_RADIUS + 1)
        return [[read(row + dy, col + dx) for dx in offsets] for dy in offsets]

    def capture_inputs(self, step, surfaces: dict) -> None:
        """Capture existing referenced surfaces on first use."""
        for name in step.input_surfaces:
            if name not in self.surfaces and name in surfaces:
                self.surfaces[name] = self.sample(surfaces[name])

    def factor_details(self, op: str, factor: np.ndarray | None) -> tuple[float | None, bool]:
        """Return the conditioned center factor and diagnostic activity.

        Only known neutral operations may be suppressed. Non-finite factors
        never establish inactivity. Edge samples use the owning tile only.
        """
        if factor is None or op not in FACTOR_OPERATIONS:
            return None, True
        values = np.asarray(factor)
        if values.ndim == 3 and values.shape[2] == 1:
            values = values[..., 0]
        if values.ndim != 2:
            return None, True
        col = self.pixel[0] - int(self.window.col_off)
        row = self.pixel[1] - int(self.window.row_off)
        center = float(values[row, col])
        neighborhood = values[max(0, row-NEIGHBOR_RADIUS):min(int(self.window.height), row+NEIGHBOR_RADIUS+1),
                              max(0, col-NEIGHBOR_RADIUS):min(int(self.window.width), col+NEIGHBOR_RADIUS+1)]
        neutral = NEUTRAL_FACTORS.get(op)
        active = neutral is None or not bool(np.all(neighborhood == neutral))
        return (center if math.isfinite(center) else None), active

    def capture_step(self, step, surfaces: dict, buffers: dict,
                     factor: np.ndarray | None = None) -> None:
        """Record the destination and effective factor of an executed step."""
        value, active = self.factor_details(step.op, factor)
        record = {"name": step.name, "op": step.op, "factor": value, "active": active}
        if step.op == "blend_surfaces":
            name = step.output_surface
            rgb = self.sample(surfaces[name])
            self.surfaces[name] = rgb
            record.update(surface=name, rgb=rgb)
        else:
            record.update(buffer=step.buffer,
                          rgb=self.sample(buffers[step.buffer]) if active else None)
        self.pipeline.append(record)

    def finish(self, step, output: np.ndarray) -> None:
        """Capture converted CHW output and write the diagnostic once."""
        self.pipeline.append({"name": step.name, "op": step.op, "buffer": step.buffer,
                              "factor": None, "active": True,
                              "rgb": self.sample(output.transpose(1, 2, 0))})
        try:
            with self.path.open("w", encoding="utf-8") as stream:
                json.dump({"pixel": self.pixel, "surfaces": self.surfaces,
                           "pipeline": self.pipeline}, stream, indent=2, allow_nan=False)
                stream.write("\n")
        except OSError as exc:
            raise JobError(f"Cannot write Pixel Trace diagnostic {self.path}: {exc}") from exc
