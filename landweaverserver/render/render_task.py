"""Execute the computational rendering pipeline for one raster tile.

``job_loops.worker_loop`` invokes ``render_task()`` inside a persistent
renderer process after synchronizing its job context and workspace. Input
rasters are already loaded into shared memory by reader processes. This
module generates factors and surfaces, crops halo margins, composites RGB
output and publishes a tile to the output pool.

The caller owns packet dispatch and error classification; the writer process
owns raster file output. This module does not launch processes or schedule
jobs.
"""

from typing import Dict, Any, Tuple
import logging

from landweaverserver.common.ipc_packets import RenderPacket, WriterPacket, window_from_rect
from landweaverserver.pipeline.worker_contexts import WorkerContext
from landweaverserver.render.pixel_trace import PixelTrace, contains_pixel
import numpy as np
import rasterio
from rasterio.windows import Window

LOGGER = logging.getLogger(__name__)
DEBUG = False


def render_task(*, packet, ctx, workspace, out_pool, pool_map):
    """Render one tile from shared-memory inputs into a shared output slot.

    Generate factors and surfaces over the expanded compute window, crop them
    to the target tile, and execute the configured compositing pipeline. Attach
    a pixel trace when the requested pixel falls inside this tile. Acquire and
    populate an output slot, returning a packet for the writer loop to enqueue.
    If output publication fails after slot acquisition, release the slot.

    Failures are logged with job, tile, window and last entered stage, then
    reraised unchanged for the worker loop to classify. In particular,
    ``JobError`` retains its existing job-scoped error semantics.

    Args:
        packet: Render packet containing job and tile IDs, target window and
            shared-memory input block references.
        ctx: Worker-local job context with anchor, themes and pipeline settings.
        workspace: Reusable render workspace with factor, surface and
            compositing engines synchronized by the caller.
        out_pool: Shared-memory pool used to publish rendered output tiles.
        pool_map: Mapping of source IDs to shared-memory input pools.

    Returns:
        WriterPacket: Tile output and source references for downstream writing
        and resource accounting.
    """
    stage = "prepare shared-memory inputs"
    try:
        data_2d, masks_2d, window, h, w = _prepare_compute_context(
            packet, ctx, pool_map,
        )

        stage = "generate factors"
        raw_factors = workspace.factor_eng.generate_factors(
            data_2d, masks_2d, window, ctx.anchor_key,
        )
        factors_2d = {k: np.squeeze(f) for k, f in raw_factors.items()}

        stage = "generate surfaces"
        surface_blocks = workspace.surface_eng.generate_surfaces(
            data_2d=data_2d,
            masks_2d=masks_2d,
            factors_2d=factors_2d,
            style_engine=ctx.themes,
            surface_inputs=ctx.surface_inputs,
            noises=workspace.factor_eng.noise_registry,
            window=window,
            anchor_key=ctx.anchor_key,
        )

        stage = "crop factors and surfaces"
        anchor_ref = packet.block_map[ctx.anchor_key]
        slices = anchor_ref.inner_slices or (slice(None), slice(None))
        surfaces_in = _slice_collection(surface_blocks, slices)
        factors_in = _slice_collection(factors_2d, slices)

        stage = "compositing pipeline"
        trace = None
        if ctx.trace_pixel is not None:
            tile_window = window_from_rect(packet.window_rect)
            if contains_pixel(tile_window, ctx.trace_pixel):
                if ctx.pixel_trace_path is None:
                    raise ValueError("Pixel Trace output path is missing.")
                trace = PixelTrace(ctx.trace_pixel, tile_window, ctx.pixel_trace_path)
                
        img_block = workspace.compositor.run_pipeline(
            surfaces_in, factors_in, ctx.pipeline, trace=trace,
        )
        img_block = img_block[:, :h, :w]

        stage = "publish output tile"
        out_slot = out_pool.acquire()
        try:
            out_ref = out_pool.write(
                out_slot,
                data=img_block,
                mask=np.ones((1, h, w), dtype=np.float32),
                inner_slices=None,
            )
            return WriterPacket(
                job_id=packet.job_id,
                tile_id=packet.tile_id,
                window_rect=packet.window_rect,
                refs=packet.block_map,
                out_ref=out_ref,
                read_duration=packet.read_duration,
                render_duration=0,
                img_block=img_block,
            )
        except Exception:
            # The output slot remains ours until the WriterPacket is returned.
            out_pool.release(out_slot)
            raise
    except Exception as exc:
        # Log once at the tile boundary, regardless of how the worker loop
        # classifies the failure. Exception notes from individual operations
        # appear in the traceback on Python 3.11+.
        LOGGER.error(
            "Render tile failed: job=%s tile=%s window=%s stage=%s "
            "exception=%s: %s",
            getattr(packet, "job_id", "?"),
            getattr(packet, "tile_id", "?"),
            getattr(packet, "window_rect", "?"),
            stage,
            type(exc).__name__,
            exc,
            exc_info=True,
        )
        raise


def _prepare_compute_context(packet: RenderPacket, ctx: WorkerContext, pool_map):
    """Map shared-memory inputs and derive the halo-expanded compute window.

    Args:
        packet: Tile packet containing input references and target rectangle.
        ctx: Worker context identifying the anchor source.
        pool_map: Mapping of source IDs to shared-memory input pools.

    Returns:
        Tuple containing source data planes, validity-mask planes, expanded
        compute window for spatial noise sampling, target height and target width.
    """
    # 1. Determine the target output dimensions
    inner_window = window_from_rect(packet.window_rect)
    h, w = int(inner_window.height), int(inner_window.width)

    # 2. Map shared memory buffers into local process views (3D)
    raw_blocks = {k: pool_map[k].view(ref) for k, ref in packet.block_map.items()}

    # 3. FIREWALL: Squeeze to strictly 2D working planes
    data_2d = {k: np.squeeze(blk.data[0]) for k, blk in raw_blocks.items()}
    masks_2d = {k: np.squeeze(blk.mask[0]) for k, blk in raw_blocks.items()}

    # 4. Coordinate Calculation (Halo / Padding logic)
    anchor_blk_ref = packet.block_map[ctx.anchor_key]
    r_pad = anchor_blk_ref.inner_slices[0].start if anchor_blk_ref.inner_slices else 0
    c_pad = anchor_blk_ref.inner_slices[1].start if anchor_blk_ref.inner_slices else 0

    # Define the expanded spatial window used for noise sampling
    comp_h, comp_w = data_2d[ctx.anchor_key].shape[:2]
    compute_window = rasterio.windows.Window(col_off=inner_window.col_off - c_pad,
                                             row_off=inner_window.row_off - r_pad, width=comp_w,
                                             height=comp_h)

    return data_2d, masks_2d, compute_window, h, w


def _slice_collection(collection: Dict[Any, np.ndarray], slices: Tuple[slice, slice]):
    """Crop each array to the tile interior while retaining trailing dimensions.

    Args:
        collection: Mapping of identifiers to factor or surface arrays.
        slices: Row and column slices defining the tile interior.

    Returns:
        Mapping with the same identifiers and cropped array views.
    """
    sy, sx = slices
    return {k: v[sy, sx, ...] for k, v in collection.items()}
