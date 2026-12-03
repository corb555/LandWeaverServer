from landweaverserver.common.ipc_packets import WriterPacket, BlockReadPacket, window_from_rect
from landweaverserver.pipeline.worker_contexts import WorkerContext, WriterContext
from landweaverserver.render.compositing_engine import CompositingEngine
from landweaverserver.render.factor_engine import FactorEngine
from landweaverserver.render.noise_engine import NoiseEngine
from landweaverserver.render.surface_engine import SurfaceEngine
import rasterio
from rasterio.windows import Window

DEBUG = False


def read_task(packet: BlockReadPacket, io_manager, data_buffer, mask_buffer):
    """
    Reads data into provided buffers.
    """
    window = window_from_rect(packet.window_rect)

    # Execute the direct-write read into the buffers provided by the caller
    io_manager.read_into_buffer(key=packet.source_id, window=window, halo=packet.halo,
                                out_data=data_buffer, out_mask=mask_buffer)


def write_task(*, packet: WriterPacket, ctx: WriterContext, out_pool) -> None:
    """
    Write a rendered tile to disk and release transient output resources.
    """
    try:
        window = window_from_rect(packet.window_rect)
        local_window = rasterio.windows.Window(
            col_off=int(window.col_off) - int(ctx.write_offset_col),
            row_off=int(window.row_off) - int(ctx.write_offset_row), width=int(window.width),
            height=int(window.height))

        if packet.img_block is None:
            raise ValueError("Packet img is empty.")

        ctx.dst.write(packet.img_block, window=local_window)

    finally:
        # Ensure the  slot is ALWAYS returned to the pool,
        # even if the disk write failed. This prevents pool exhaustion.
        if packet.out_ref:
            out_pool.release(packet.out_ref.slot_id)


class RenderWorkspace:
    def __init__(self):
        self.factor_eng = None
        self.surface_eng = None
        self.compositor = CompositingEngine()
        self.current_geography_hash = None
        self.current_logic_hash = None
        self.current_style_hash = None
        self.current_topology_hash = None

    def sync_to_context(self, wkr_ctx: WorkerContext):
        res = wkr_ctx.resources
        needs_style_sync = False

        # 1. TOPOLOGY CHANGED OR LOGIC CHANGED
        if (
                res.topology_hash != self.current_topology_hash or res.logic_hash !=
                self.current_logic_hash):
            #  identify the culprit
            tag = "TOPOLOGY" if res.topology_hash != self.current_topology_hash else "LOGIC"

            noise_lib = NoiseEngine(wkr_ctx.render_cfg, wkr_ctx.render_cfg.noises)
            noise_lib.attach_providers_shm()

            self.factor_eng = FactorEngine(wkr_ctx.render_cfg, wkr_ctx.themes, noise_lib,
                                           wkr_ctx.render_cfg.factors, res, None)

            # Update local state to stop further triggers
            self.current_topology_hash = res.topology_hash
            self.current_logic_hash = res.logic_hash
            needs_style_sync = True

        # 2. STYLE CHANGED
        if res.style_hash != self.current_style_hash:
            self.surface_eng = SurfaceEngine(wkr_ctx.render_cfg)
            self.current_style_hash = res.style_hash
            needs_style_sync = True

        # 3. CONSOLIDATED SYNC
        if needs_style_sync:
            self.setup_style_state(wkr_ctx)

    def setup_style_state(self, wkr_ctx: WorkerContext):
        """
        Synchronizes the persistent engines with the current job's context.
        """
        # 1. HYDRATE the specific Registry instance provided by the current job.
        wkr_ctx.themes.load_metadata(wkr_ctx.render_cfg)
        wkr_ctx.themes.load_theme_style()

        # 2. PUSH the new worldview into the Factor Engine.
        if self.factor_eng:
            # Re-link the engine to the fresh unpickled registry and config.
            self.factor_eng.update_render_context(wkr_ctx.render_cfg, wkr_ctx.themes)

        # 3. SYNC the Surface Engine.
        # Ensure the ramp synthesis logic is using the current job's resource paths.
        if self.surface_eng:
            self.surface_eng.configure_surface(wkr_ctx.resources)


def print_statistics(stats: dict, proc_start: float, launch_elapsed: float, registry_meta: dict):
    """
    Prints the Engine Tuning Report.

    Args:
        stats: {read, render, write, idle, count}
        proc_start: Time when writer process began loop
        launch_elapsed: Time from CLI start to engine start (Launch Tax)
        registry_meta: {hits, misses, static_used, static_total, is_cold}
    """
    # 1. TIME CALCULATIONS
    count = stats["count"] or 1  # prevent div by zero
    avg_read = stats["read"] / count
    avg_render = stats["render"] / count
    avg_write = stats["write"] / count

    # 2. CACHE MATH
    total_reqs = registry_meta["hits"] + registry_meta["misses"]
    hit_ratio = (registry_meta["hits"] / total_reqs * 100) if total_reqs > 0 else 0
    cache_state = "COLD (Priming)" if registry_meta["is_cold"] else "WARM"

    # 3. BALANCE ANALYSIS
    # If render time is significantly higher than Read time, you are CPU bound.
    # If Idle time is high, workers are starving.
    balance_ratio = stats["render"] / max(stats["read"], 0.001)

    print("\n" + "=" * 60)
    print(f"{'ENGINE TUNING REPORT':^60}")
    print("=" * 60)

    # --- SECTION: CACHE ---
    print(f"CACHE PERFORMANCE [{cache_state}]:")
    print(f"  Hits:          {registry_meta['hits']} ({hit_ratio:2.1f}%)")
    print(f"  Misses:        {registry_meta['misses']}")
    print(
        f"  SHM Saturation: Static {registry_meta['static_used']}/{registry_meta['static_total']}")

    # Suggested Action for Cache
    if hit_ratio < 20 and not registry_meta["is_cold"]:
        print("  ADVICE:        Low hit ratio. Increase static_ratio in config.")
    elif registry_meta['static_used'] == registry_meta['static_total']:
        print("  ADVICE:        Static zone full. Increase total SHM slots.")
    print("-" * 60)

    # --- SECTION: PROCESS BALANCE ---
    print(f"{'Stage':<12} | {'Total Time':<10} | {'Avg/Tile':<10} | {'Status'}")
    print(f"{'-' * 12}-|-{'-' * 10}-|-{'-' * 10}-|-{'-' * 10}")

    read_status = "Bottleneck" if balance_ratio < 0.5 else "Efficient"
    render_status = "Saturated" if balance_ratio > 2.0 else "Balanced"

    print(f"{'Reading':<12} | {stats['read']:9.2f}s | {avg_read:9.3f}s | {read_status}")
    print(f"{'Rendering':<12} | {stats['render']:9.2f}s | {avg_render:9.3f}s | {render_status}")
    print(f"{'Writing':<12} | {stats['write']:9.2f}s | {avg_write:9.3f}s | "
          f"{'Idle' if stats['idle'] > stats['write'] else 'Busy'}")

    print("-" * 60)

    # --- SECTION: QUEUE HEALTH ---
    # Idle time measures the gaps where the Writer was waiting for the Renderers
    print(f"WRITER STARVATION: {stats['idle']:5.2f}s (Writer was waiting for work)")

    # --- FINAL ADVICE ---
    if balance_ratio > 2.5:
        print("\nACTION: System is COMPUTE BOUND. Increase RENDERER_COUNT.")
    elif balance_ratio < 0.4:
        print("\nACTION: System is IO BOUND. Increase READER_COUNT.")
    else:
        print("\nACTION: pipeline is well-balanced.")

    print("=" * 60 + "\n")
