from typing import Dict, Any, Tuple
import logging

LOGGER = logging.getLogger(__name__)

from landweaverserver.common.ipc_packets import RenderPacket, WriterPacket, window_from_rect
from landweaverserver.pipeline.worker_contexts import WorkerContext
from landweaverserver.render.pixel_trace import PixelTrace, contains_pixel
import numpy as np
import rasterio
from rasterio.windows import Window

DEBUG = False


def render_task(*, packet, ctx, workspace, out_pool, pool_map):
    """Render one tile and diagnose failures without changing error policy.

    Every failure is logged with the job, tile, spatial window, and last
    entered processing stage. Original exceptions and tracebacks propagate to
    the worker loop unchanged; in particular, ``JobError`` remains recoverable
    according to the worker's existing policy.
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
    """
    Rehydrates shared memory and calculates the expanded spatial context.

    Returns:
        tuple: (data_2d, masks_2d, compute_window, target_h, target_w)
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
    sy, sx = slices
    return {k: v[sy, sx, ...] for k, v in collection.items()}
