"""Shared raster preview geometry for Render and Build workflows.

Bookmarks are normalized row/column positions. These functions calculate a
window around that position and, when needed, convert it to the source CRS's
geographic bounds for GDAL's ``-te xmin ymin xmax ymax`` argument.
"""

from __future__ import annotations

import math
from typing import Protocol

from affine import Affine
from rasterio.windows import Window, bounds as window_bounds

MAX_PREVIEW_PIXELS = 8_000
WINDOW_ALIGNMENT_PIXELS = 256


class RasterGeometry(Protocol):
    """Minimal raster metadata required for preview geometry."""

    width: int
    height: int
    transform: Affine


def calculate_preview_window(
    src: RasterGeometry,
    render_fraction: float,
    rel_x: float,
    rel_y: float,
) -> Window:
    """Calculate the existing Render preview window from a normalized focus.

    Preserves the original capped dimension calculation, 256-pixel offset
    alignment, and final edge clamping. It does not add any halo or padding.

    Args:
        src: Raster with width and height (a Rasterio dataset is suitable).
        render_fraction: Fraction of capped source dimensions to preview.
        rel_x: Normalized horizontal (column) focus position.
        rel_y: Normalized vertical (row) focus position.

    Returns:
        A window in source pixel coordinates.

    Raises:
        ValueError: If dimensions, fraction, or focus values are invalid.
    """
    full_w, full_h = src.width, src.height
    if not isinstance(full_w, int) or not isinstance(full_h, int) or min(full_w, full_h) <= 0:
        raise ValueError("Preview source dimensions must be positive integers.")
    if not all(math.isfinite(float(value)) for value in (render_fraction, rel_x, rel_y)):
        raise ValueError("Preview fraction and focus coordinates must be finite.")
    if not 0.0 < render_fraction <= 1.0:
        raise ValueError("Preview fraction must be greater than 0 and no more than 1.")
    if not (0.0 <= rel_x <= 1.0 and 0.0 <= rel_y <= 1.0):
        raise ValueError("Preview focus coordinates must be between 0 and 1.")

    target_w = max(1, int(min(full_w, MAX_PREVIEW_PIXELS) * render_fraction))
    target_h = max(1, int(min(full_h, MAX_PREVIEW_PIXELS) * render_fraction))

    col_off = int(full_w * rel_x) - (target_w // 2)
    row_off = int(full_h * rel_y) - (target_h // 2)

    col_off = (max(0, col_off) // WINDOW_ALIGNMENT_PIXELS) * WINDOW_ALIGNMENT_PIXELS
    row_off = (max(0, row_off) // WINDOW_ALIGNMENT_PIXELS) * WINDOW_ALIGNMENT_PIXELS

    col_off = max(0, min(col_off, full_w - target_w))
    row_off = max(0, min(row_off, full_h - target_h))

    return Window(
        col_off,
        row_off,
        min(target_w, full_w - col_off),
        min(target_h, full_h - row_off),
    )


def calculate_preview_extent(
    src: RasterGeometry,
    render_fraction: float,
    rel_x: float,
    rel_y: float,
) -> tuple[float, float, float, float]:
    """Calculate a preview extent suitable for GDAL ``-te``.

    The returned coordinates use ``src.transform`` and the source raster's
    CRS. No reprojection or spatial padding is performed. Build callers must
    supply a source whose CRS matches the target ``Dem-Canonical.te`` CRS.

    Args:
        src: Raster with width, height, and affine transform.
        render_fraction: Fraction of capped source dimensions to preview.
        rel_x: Normalized horizontal focus position.
        rel_y: Normalized vertical focus position.

    Returns:
        Tuple of ``(xmin, ymin, xmax, ymax)`` in the source CRS.

    Raises:
        ValueError: If the raster lacks a usable affine transform.
    """
    window = calculate_preview_window(src, render_fraction, rel_x, rel_y)
    transform = getattr(src, "transform", None)
    if not isinstance(transform, Affine):
        raise ValueError("Preview source must have an affine geotransform.")
    return tuple(float(value) for value in window_bounds(window, transform))
