"""Own the server's persistent worker processes and shared-memory resources.

``PipelineRuntime.start()`` creates and starts reader, renderer and writer
processes using the multiprocessing ``spawn`` context. The process targets
are ``reader_loop``, ``worker_loop`` and ``writer_loop`` in ``job_loops``.
These processes serve successive jobs rather than being created per tile.

The runtime owns IPC queues, shared-memory pools, the slot registry and the
shared job-context store. ``PipelineOrchestrator`` controls individual jobs
and dispatches work through these resources; it does not create workers.
The runtime also manages the lifetime of the registered noise engine.
"""

from contextlib import ExitStack
import multiprocessing as mp
import traceback
from typing import Dict, List, Optional, Tuple

from landweaverserver.common.ipc_packets import Envelope, Op
from landweaverserver.pipeline.job_context import JobContextStore
from landweaverserver.pipeline.job_loops import worker_loop, reader_loop, writer_loop
from landweaverserver.pipeline.shared_memory import PoolSpec, SharedMemoryPool, SlotRegistry
from landweaverserver.pipeline.system_config import SystemConfig
from landweaverserver.render.noise_engine import NoiseEngine
import numpy as np


class PipelineRuntime:
    """Manage process creation, shared resources and server-level teardown.

    Construction creates IPC queues and initializes resource references. Call
    ``start()`` to allocate shared memory and launch the configured worker
    processes. Job contexts are published through ``update_context()`` before
    the orchestrator dispatches tiles. Call ``stop()`` for process shutdown
    followed by resource reclamation.

    Args:
        engine_cfg: System configuration containing worker counts, pool sizing
            and halo settings.
        source_specs: Mapping of source identifiers to source specifications
            used to allocate input pools.
        profile: Enable cProfile for renderer zero only.
    """
    def __init__(self, engine_cfg: 'SystemConfig', source_specs, *, profile: bool = False):
        self._cleaned = False
        self._stopped = False
        self.engine_cfg = engine_cfg
        self.stack = ExitStack()
        self.system_params = self.engine_cfg.get("system", {})
        self.source_specs = source_specs
        self.profile = profile

        # Resource Containers
        self.pool_map: Dict[str, SharedMemoryPool] = {}
        self.output_pool: Optional[SharedMemoryPool] = None
        self.registry: Optional[SlotRegistry] = None
        self.ctx_store: Optional['JobContextStore'] = None

        # TODO noise_eng should probably not be in this
        self.noise_eng: Optional['NoiseEngine'] = None

        self.ctx_mp = mp.get_context("spawn")

        # IPC Queues
        self.status_q = self.ctx_mp.Queue()
        self.reader_q = self.ctx_mp.Queue()
        self.worker_q = self.ctx_mp.Queue()
        self.writer_q = self.ctx_mp.Queue()
        self.response_q = self.ctx_mp.Queue()

        # Process Handles
        self.reader_procs: List[mp.Process] = []
        self.worker_procs: List[mp.Process] = []
        self.writer_proc: Optional[mp.Process] = None

    def start(self) -> None:
        """Allocate shared resources and launch persistent child processes.

        Create the shared job-context store, input/output pools and slot registry.
        Construct reader and renderer processes according to the configured counts,
        plus one writer process. Each process receives its stage queues and the
        shared-memory resources it needs. Start all processes using ``Process.start()``.

        Renderer processes are named ``RasterRender_<index>`` and execute
        ``job_loops.worker_loop``. This is the process creation point, not the
        per-job launch point in ``PipelineOrchestrator``. Profiling, when
        enabled, is passed explicitly to renderer zero under ``spawn``.
        """
        print("[PipelineRuntime] Startup...")

        # Shared Memory Context Side-channel
        self.ctx_store = JobContextStore()
        self.stack.callback(self.ctx_store.cleanup)

        # Pre-allocate SHM Pools & Partition Registry
        self._initialize_shm_pools(input_slots=self.system_params.get("input_slots"),
                                   num_renderers=self.system_params.get("renderer_count"),
                                   num_readers=self.system_params.get("reader_count"),
                                   buffer_factor=self.system_params.get("transit_buffer_factor"),
                                   source_specs=self.source_specs)

        shm_name = self.ctx_store.shm.name

        self.reader_procs = [self.ctx_mp.Process(target=reader_loop,
                                                 args=(self.reader_q, self.status_q, shm_name,
                                                       self.pool_map), name=f"RasterRead_{i}", ) for
                             i in range(self.system_params.get("reader_count"))]

        self.worker_procs = [self.ctx_mp.Process(target=worker_loop,
                                                 args=(self.worker_q, self.writer_q, self.status_q,
                                                       shm_name, self.output_pool, self.pool_map,),
                                                 kwargs={"profile": self.profile and i == 0},
                                                 name=f"RasterRender_{i}", ) for i in
                             range(self.system_params.get("renderer_count"))]

        self.writer_proc = self.ctx_mp.Process(target=writer_loop,
                                               args=(self.writer_q, self.status_q, shm_name,
                                                     self.output_pool), name="RasterWrite_1", )

        for proc in self.reader_procs + self.worker_procs + [self.writer_proc]:
            if proc is not None:
                proc.start()

        print(f"[PipelineRuntime] Workers Ready. SHM Store: {shm_name}")

    def stop(self) -> None:
        """
        Stop all worker processes and reclaim runtime resources.

        Shutdown sequence:
        1. Flip the shared global state to SHUTDOWN so active workers can
           observe cancellation immediately.
        2. Send one SHUTDOWN envelope per worker process.
        3. Join each process gracefully, then force terminate if needed.
        4. Unlink shared memory and close IPC via ``cleanup()``.

        This method is idempotent.
        """
        if self._stopped:
            return

        self._stopped = True

        # 1. Global shutdown signal
        if self.ctx_store:
            try:
                self.ctx_store.set_shutdown()
            except Exception as exc:
                print(f"   ⚠️ Failed to set shutdown state: {exc}")

        # 2. Poison pills
        self._send_shutdown_envelopes()

        # 3. Graceful join with forceful fallback
        print("[PipelineRuntime] Waiting for worker processes to exit...", end="", flush=True)
        self._stop_process_group(self.reader_procs)
        self._stop_process_group(self.worker_procs)
        self._stop_process_group([self.writer_proc])
        print(" ✅")

        # 4. Final resource reclamation
        self.cleanup()

    def _send_shutdown_envelopes(self) -> None:
        """Send one shutdown envelope per worker process."""
        for _ in self.reader_procs:
            self.reader_q.put(Envelope(op=Op.SHUTDOWN, payload=None))

        for _ in self.worker_procs:
            self.worker_q.put(Envelope(op=Op.SHUTDOWN, payload=None))

        if self.writer_proc is not None:
            self.writer_q.put(Envelope(op=Op.SHUTDOWN, payload=None))

    @staticmethod
    def _stop_process_group(
            procs: List[Optional[mp.Process]], join_timeout_s: float = 1.0,
            terminate_join_timeout_s: float = 0.2, ) -> None:
        """
        Join a list of processes and force terminate any that remain alive.

        Args:
            procs: Process list to stop.
            join_timeout_s: Grace period for normal shutdown.
            terminate_join_timeout_s: Final join timeout after terminate().
        """
        for proc in procs:
            if proc is None:
                continue

            if not proc.is_alive():
                continue

            proc.join(timeout=join_timeout_s)

            if proc.is_alive():
                print(f"   ⚠️ Process {proc.name} unresponsive. Force terminating...")
                proc.terminate()
                proc.join(timeout=terminate_join_timeout_s)

    def sync_to_geography(self, region_id: str):
        """Invalidate the slot cache when the geographic region changes.

        Args:
            region_id: Region identifier used to distinguish cached source blocks.
        """
        if self.registry.context_id != region_id:
            print(f"[System] New region ({region_id[:8]}). Purging Slot Cache.")
            self.registry.reset_context(region_id)

    def _initialize_shm_pools(
            self, input_slots: int, num_renderers: int, num_readers: int, buffer_factor: float,
            source_specs, ) -> None:
        """Allocate SHM segments and calculate the static/transit partition."""
        block_h, block_w = 256, 256
        max_halo = self.engine_cfg.get("system.max_halo", 0)
        pool_h = block_h + 2 * max_halo
        pool_w = block_w + 2 * max_halo

        num_sources = len(source_specs)

        for drv_key, spec_cfg in source_specs.items():
            val_dtype = spec_cfg.dtype
            if val_dtype is None:
                val_dtype = np.dtype("float32")

            spec = PoolSpec(data_shape=(1, pool_h, pool_w), data_dtype=val_dtype,
                            mask_shape=(1, pool_h, pool_w), mask_dtype=np.dtype(np.float32), )

            pool = SharedMemoryPool(spec, input_slots, prefix=f"tr_{drv_key}")
            self.stack.callback(pool.cleanup)
            self.pool_map[drv_key] = pool

        out_slots = int(max(16, int(num_renderers * buffer_factor)))
        out_spec = PoolSpec(data_shape=(3, 256, 256), data_dtype=np.dtype(np.uint8),
                            mask_shape=(1, 256, 256), mask_dtype=np.dtype(np.float32), )
        self.output_pool = SharedMemoryPool(out_spec, slots=out_slots, prefix="tr_output")
        self.stack.callback(self.output_pool.cleanup)

        static_count, transit_count = calculate_shm_partitions(total_slots=input_slots,
                                                               num_renderers=num_renderers,
                                                               num_readers=num_readers,
                                                               num_sources=num_sources,
                                                               buffer_factor=buffer_factor, )

        self.registry = SlotRegistry(pool_map=self.pool_map, context_id="boot",
                                     static_count=static_count, )

        emit_memory_plan_report(
            MemoryPlanReport(input_slots=input_slots, num_renderers=num_renderers,
                             num_readers=num_readers, num_sources=num_sources,
                             buffer_factor=buffer_factor, static_count=static_count,
                             transit_count=transit_count, out_slots=out_slots, ))

    def manage_noise_engine(self, noise_eng: 'NoiseEngine'):
        """Register the active noise engine and unlink its predecessor's shared memory.

        Args:
            noise_eng: Noise engine whose shared-memory lifetime the runtime will
                manage. Cleanup failures for the superseded engine are reported.
        """
        if self.noise_eng is not None:
            print("   - Unlinking superseded Noise Library...")
            try:
                self.noise_eng.cleanup(unlink=True)
            except Exception as exc:
                print(f"   ⚠️ Warning unlinking old noise library: {exc}")

        self.noise_eng = noise_eng

    def cleanup(self):
        """Reclaim runtime-owned resources without joining worker processes.

        Unlink noise shared memory, close the resource exit stack and clear pool,
        registry, context-store and queue references. This method is idempotent.
        Use ``stop()`` for orderly process shutdown before resource reclamation.
        """
        if self._cleaned:
            return


        # 1. Noise cleanup
        if self.noise_eng:
            try:
                self.noise_eng.cleanup(unlink=True)
                self.noise_eng = None
            except Exception as exc:
                traceback.print_exc()
                print(f"   ⚠️ Noise cleanup error: {exc}")

        # 2. ExitStack resource unlink
        try:
            self.stack.close()
        except Exception as exc:
            print(f"   ⚠️ Error during ExitStack closure: {exc}")

        # 3. Reference clearing
        self.pool_map.clear()
        self.output_pool = None
        self.registry = None
        self.ctx_store = None
        self.status_q = None
        self.reader_q = None
        self.worker_q = None
        self.writer_q = None
        self.response_q = None

        self._cleaned = True
        print("✅ [PipelineRuntime] Cleanup complete.")

    def update_context(self, job_id: str, reader_data, worker_data, writer_data):
        """Publish job-specific contexts to the existing worker processes.

        The orchestrator must call this before dispatching tile work. Workers load
        their local contexts from the shared store as packets arrive.

        Args:
            job_id: Identifier of the job being published.
            reader_data: Prepared reader context.
            worker_data: Prepared renderer context.
            writer_data: Prepared writer context.

        Raises:
            RuntimeError: If the shared context store has not been initialized.
        """
        if not self.ctx_store:
            raise RuntimeError("Engine not initialized.")

        self.ctx_store.write_contexts(job_id, reader_data, worker_data, writer_data)

    def cancel_active_job(self):
        """Interrupt workers by setting the SHM state to CANCEL."""
        if self.ctx_store:
            print("🛑 [Engine] Global State: CANCEL")
            self.ctx_store.set_job_cancel()

    def set_engine_idle(self):
        """Set the global SHM state to IDLE."""
        if self.ctx_store:
            self.ctx_store.set_idle()

    def set_engine_shutdown(self):
        """Set the global SHM state to SHUTDOWN."""
        if self.ctx_store:
            self.ctx_store.set_shutdown()


"""Shared-memory partition reporting utilities."""

from dataclasses import dataclass

STATIC_CACHE_WARN_RATIO = 0.20
CACHE_PADDING_SLOTS = 100
SEPARATOR_WIDTH = 60


@dataclass(frozen=True)
class MemoryPlanReport:
    """Computed values used for SHM partition reporting.

    Args:
        input_slots: Total input slots per source.
        num_renderers: Number of renderer workers.
        num_readers: Number of reader workers.
        num_sources: Number of configured input sources.
        buffer_factor: Transit/output buffer scaling factor.
        static_count: Number of static-cache slots.
        transit_count: Number of transit slots.
        out_slots: Number of output-pool slots.
    """

    input_slots: int
    num_renderers: int
    num_readers: int
    num_sources: int
    buffer_factor: float
    static_count: int
    transit_count: int
    out_slots: int

    @property
    def load(self) -> int:
        """Return the pipeline load estimate."""
        return self.num_renderers * self.num_sources + self.num_readers

    @property
    def static_cache_ratio(self) -> float:
        """Return the static-cache share of the input pool."""
        return 0.0 if self.input_slots <= 0 else self.static_count / self.input_slots

    @property
    def min_transit_slots(self) -> int:
        """Return the minimum healthy transit-slot count."""
        return self.num_renderers * self.num_sources


def emit_memory_plan_report(report: MemoryPlanReport) -> None:
    """Print a detailed shared-memory plan report.

    Args:
        report: Precomputed shared-memory plan values.
    """
    print("\n[MemoryPlan] Partitioning:")
    print(f"   - Total Pool Size:  {report.input_slots:4} slots per source "
          f"('config: input_slots')")
    print(f"   - Transit Pool:     {report.transit_count:4} slots "
          f"(Load x transit_buffer_factor: {report.buffer_factor})")
    print(f"          - Load:      {report.load} "
          f"({report.num_renderers} Renderers × {report.num_sources} Sources + "
          f"{report.num_readers} Readers)")
    print(f"   - Static Cache:    {report.static_count:4} slots "
          f"(Remaining slots for Cache)\n")
    print(f"   - Output Pool:     {report.out_slots:4} slots "
          f"(Write-buffer for {report.num_renderers} Renderers x "
          f"transit_buffer_factor)")

    print("\n   💡 [Optimization Tips]:")

    if report.static_cache_ratio < STATIC_CACHE_WARN_RATIO:
        suggested_input_slots = report.transit_count + CACHE_PADDING_SLOTS
        print("   ⚠️  Warning: Static Cache is very small (<20%). Previews may be slow.")
        print(f"      To fix: Increase 'input_slots' in system.yml to at least "
              f"{suggested_input_slots}.")
    else:
        print("   ✅  Static Cache is healthy.")

    if report.transit_count < report.min_transit_slots:
        print("   🛑 Critical: Transit Pool is under-sized! Potential for pipeline deadlock.")
        print("      To fix: Increase 'input_slots' or decrease 'transit_buffer_factor'.")
    else:
        print("   ✅  Transit Pool is healthy.")

    print(f"   - To change Transit Pool, adjust 'config: transit_buffer_factor' "
          f"(Current: {report.buffer_factor})")
    print("   - Source Count is the number of entries in source_specs")
    print("-" * SEPARATOR_WIDTH + "\n")


def calculate_shm_partitions(
        total_slots: int, num_renderers: int, num_readers: int,  # New parameter
        num_sources: int, buffer_factor: float = 2.0, max_transit_ratio: float = 0.8
) -> Tuple[int, int]:
    """Calculate the static-cache and transit partitions of each input pool.

    Transit demand is ``(num_renderers * num_sources + num_readers) *
    buffer_factor``, truncated to an integer and capped by ``max_transit_ratio``
    of total slots. Remaining slots form the static cache.

    Args:
        total_slots: Total slots available per source pool.
        num_renderers: Number of renderer processes.
        num_readers: Number of reader processes.
        num_sources: Number of configured sources.
        buffer_factor: Multiplier applied to active slot demand.
        max_transit_ratio: Maximum fraction allocated to transit.

    Returns:
        Tuple of static-cache slot count and transit slot count.
    """
    # 1. Calculate the 'Worst-Case' Transit Floor
    # Renderers need 'num_sources' slots each; Readers only need 1 slot each.
    active_demand = (num_renderers * num_sources) + num_readers
    transit_floor = int(active_demand * buffer_factor)

    # 2. Safety Cap
    max_transit = int(total_slots * max_transit_ratio)
    transit_count = min(transit_floor, max_transit)

    # 3. Final Static Cache Size
    static_count = max(0, total_slots - transit_count)

    return static_count, transit_count
