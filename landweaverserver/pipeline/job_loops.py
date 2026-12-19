"""Implement the persistent reader, renderer and writer process entry points.

``PipelineRuntime.start()`` launches these loops using multiprocessing
``spawn``. Each process attaches to the shared job-context store, receives
stage packets on its queue and refreshes its local context when required.
The reader fills input pools, the renderer calls ``render_task()`` for one
tile at a time, and the writer writes output tiles and finalizes files.

The orchestrator owns cancellation and job scheduling; these loops route
job-scoped errors and report fatal process failures.

Optional cProfile instrumentation is enabled explicitly for one renderer by
PipelineRuntime. Statistics accumulate across render_task calls and jobs,
excluding queue waits, context synchronization and writer dispatch. The
selected process writes one session snapshot on loop exit.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
import cProfile
import multiprocessing
from datetime import datetime
from pathlib import Path
import sys
from uuid import uuid4
from multiprocessing.queues import Queue
import signal
import traceback
from typing import Any, Optional, TypeVar

from landweaverserver.common.errors import JobError
from landweaverserver.common.ipc_packets import (BlockLoadedPacket, Envelope, JobDonePacket, Op,
                                                 TileWrittenPacket, WriterPacket, send_cancel_error,
                                                 send_fatal_error, )
from landweaverserver.pipeline.job_context import JobContextStore
from landweaverserver.pipeline.shared_memory import SharedMemoryPool
from landweaverserver.pipeline.worker_context_base import (close_worker_ctx, sync_ctx_for_packet, )
from landweaverserver.pipeline.worker_contexts import (ReaderContext, WorkerContext,
                                                       WriterContext, )
from landweaverserver.render.task_routines import (RenderWorkspace, read_task,
                                                   write_task, )
from landweaverserver.render.render_task import render_task
import setproctitle

T_CONTEXT = TypeVar("T_CONTEXT")


def process_setup(shm_name: str) -> JobContextStore:
    """Perform common child-process initialization.

    Args:
        shm_name: Shared-memory name for the job-context store.

    Returns:
        Attached job-context store for the current process.
    """
    setproctitle.setproctitle(multiprocessing.current_process().name)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    return JobContextStore(name=shm_name)


def write_profile(profiler: Optional[cProfile.Profile], worker_id: str) -> None:
    """Persist cumulative tile profiling statistics in the working directory.

    The snapshot represents the worker session, potentially spanning multiple
    jobs. Its filename includes the process name, timestamp and unique suffix.
    Report the absolute path on success or a diagnostic on a write failure.

    Args:
        profiler: Optional profiler containing accumulated tile statistics.
        worker_id: Renderer process name used in the snapshot filename.
    """
    if profiler is None:
        return

    if not profiler.getstats():
        print(f"[Profile] {worker_id}: no render tasks executed; no snapshot written.", flush=True)
        return

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"profile_{worker_id}_{timestamp}_{uuid4().hex}.pstat"
    try:
        path = Path(filename).resolve()
        profiler.dump_stats(str(path))
    except Exception as exc:
        print(f"[Profile] Failed to save {filename}: {exc}", file=sys.stderr, flush=True)
    else:
        print(f"[Profile] Saved {path}", flush=True)


def _sync_packet_context(
        *, ctx: Optional[T_CONTEXT], packet: Any, shm_store: JobContextStore,
        load_ctx: Callable[[str, JobContextStore], T_CONTEXT], err_prefix: str, ) -> Optional[
    T_CONTEXT]:
    """Synchronize local worker context to the packet job.

    This wrapper centralizes the common stale-packet / job-context refresh
    behavior used by Reader, Worker, and Writer loops.

    Args:
        ctx: Existing worker-local context, if any.
        packet: Packet carrying ``job_id``.
        shm_store: Shared job-context store.
        load_ctx: Stage-specific context loader.
        err_prefix: Human-readable stage label.

    Returns:
        Updated context, or ``None`` when the packet is stale and should be
        ignored.
    """
    return sync_ctx_for_packet(ctx=ctx, packet_job_id=packet.job_id, shm_store=shm_store,
                               load_ctx=load_ctx, err_prefix=err_prefix, )


def _route_stage_error(
        *, status_q, packet: Any, section: str, exc: Exception, ) -> bool:
    """Route a stage exception according to the shared job-error contract.

    ``JobError`` represents an expected failure scoped to the current job. It
    cancels that job while allowing the worker process to remain alive.

    Any other exception is unexpected and therefore treated as fatal. The
    worker reports the failure and terminates so the Orchestrator can begin the
    daemon shutdown path.

    Args:
        status_q: Status queue used to emit error envelopes.
        packet: Packet associated with the failure.
        section: Human-readable stage/section label.
        exc: Raised exception.

    Returns:
        ``True`` for a job-scoped error when the worker loop should continue;
        ``False`` for an unexpected fatal error when the worker should terminate.
    """
    if isinstance(exc, JobError):
        send_cancel_error(
            status_q=status_q,
            packet=packet,
            section=section,
            message=str(exc),
        )
        return True

    print(
        f"\n❌ [{section}] Programming or infrastructure error while processing "
        f"job {getattr(packet, 'job_id', '<unknown>')}: "
        f"{type(exc).__name__}: {exc}"
    )
    traceback.print_exc()
    send_fatal_error(
        status_q=status_q,
        packet=packet,
        section=section,
        exc=exc,
        include_traceback=False,
    )
    return False


def _handle_shutdown(ctx: Any) -> None:
    """Perform standard shutdown cleanup for a worker-local context.

    Args:
        ctx: Worker-local context, if any.
    """
    if ctx is not None:
        ctx.close_local_resources()


def reader_loop(
        reader_q: Queue, status_q: Queue, shm_name: str,
        pool_map: Mapping[str, SharedMemoryPool],
) -> None:
    """Run a persistent raster reader process launched by PipelineRuntime.

    Consume ``LOAD_BLOCK`` packets, refresh the reader context, fill the
    specified shared-memory data and mask views using ``read_task()`` and emit
    ``BLOCK_LOADED``. ``SHUTDOWN`` closes resources and exits; ``JOB_CANCEL``
    is a no-op because stale packets are rejected by context synchronization.

    Args:
        reader_q: Reader input queue shared by reader processes.
        status_q: Status queue for completion and error reporting.
        shm_name: Shared-memory name for the job-context store.
        pool_map: Mapping of source ID to pipeline-managed input pools.
    """
    section = f"READER {shm_name}"
    shm_store = process_setup(shm_name)
    ctx: Optional[ReaderContext] = None

    while True:
        envelope: Envelope = reader_q.get()
        packet = envelope.payload

        match envelope.op:
            case Op.SHUTDOWN:
                _handle_shutdown(ctx)
                break

            case Op.JOB_CANCEL:
                # Reader has no active cleanup action for cancel; stale packets
                # are rejected through job-id synchronization.
                print("[READER] received cancel request. No action needed.")
                continue

            case Op.LOAD_BLOCK:
                try:
                    ctx = _sync_packet_context(ctx=ctx, packet=packet, shm_store=shm_store,
                                               load_ctx=load_reader_job_ctx, err_prefix=section, )
                    if ctx is None:
                        continue

                    # Pipeline owns pools and slot lifecycle; the render layer
                    #  receives the views to fill.
                    pool = pool_map[packet.source_id]
                    data_view = pool.data_buf[packet.target_slot_id]
                    mask_view = pool.mask_buf[packet.target_slot_id]

                    duration = read_task(packet, ctx.io, data_view, mask_view)

                    status_q.put(Envelope(op=Op.BLOCK_LOADED,
                                          payload=BlockLoadedPacket(job_id=packet.job_id,
                                                                    tile_id=packet.tile_id,
                                                                    source_id=packet.source_id,
                                                                    read_duration=duration, ), ))
                except Exception as exc:
                    should_continue = _route_stage_error(
                        status_q=status_q,
                        packet=packet,
                        section=section,
                        exc=exc,
                    )
                    if not should_continue:
                        break

            case _:
                # Unknown messages are explicit no-ops
                continue

    close_worker_ctx(ctx)


def worker_loop(
        worker_q: Queue, writer_q: Queue, status_q: Queue, shm_name: str,
        out_pool: SharedMemoryPool, pool_map: Mapping[str, SharedMemoryPool],
        *, profile: bool = False,
) -> None:
    """Run the persistent renderer process and execute individual tile tasks.

    Launched by ``PipelineRuntime.start()`` as ``RasterRender_<index>``.
    Consume ``RENDER_TILE`` packets, synchronize the local job context and
    reusable ``RenderWorkspace``, call ``render_task()`` and forward the
    resulting ``WRITE_TILE`` packet directly to the writer queue.

    ``SHUTDOWN`` closes local resources and exits. ``JOB_CANCEL`` is a no-op;
    stale tile packets are rejected during context synchronization.
    Job-scoped errors allow the loop to continue; unexpected stage errors
    are reported as fatal and terminate the loop.

    When profiling is enabled, one profiler accumulates statistics exclusively
    around render_task calls across jobs. Queue waits, workspace synchronization
    and writer dispatch are excluded. The snapshot is written on loop exit.

    Args:
        worker_q: Renderer input queue shared by renderer processes.
        writer_q: Writer queue for downstream output packets.
        status_q: Status queue for error reporting.
        shm_name: Shared-memory name for the job-context store.
        out_pool: Pipeline-managed output shared-memory pool.
        pool_map: Mapping of source ID to pipeline-managed input pools.
        profile: Enable cumulative cProfile instrumentation for this process.
    """
    section = "WORKER"
    shm_store = process_setup(shm_name)
    profiler = cProfile.Profile() if profile else None
    ctx: Optional[WorkerContext] = None
    workspace = RenderWorkspace()

    try:
        while True:
            envelope: Envelope = worker_q.get()
            packet = envelope.payload

            match envelope.op:
                case Op.SHUTDOWN:
                    _handle_shutdown(ctx)
                    break

                case Op.JOB_CANCEL:
                    # Worker does not own cancel policy. It returns to the queue and
                    # stale packets are rejected through the active job context.
                    print(f"[WORKER] received cancel request. No action needed.")
                    continue

                case Op.RENDER_TILE:
                    try:
                        ctx = _sync_packet_context(ctx=ctx, packet=packet, shm_store=shm_store,
                                                   load_ctx=load_worker_job_ctx, err_prefix=section, )
                        if ctx is None:
                            continue

                        # Refresh render-side derived state if the job context
                        # changed.
                        workspace.sync_to_context(ctx)

                        if profiler is None:
                            result = render_task(packet=packet, ctx=ctx, workspace=workspace,
                                                 out_pool=out_pool, pool_map=pool_map, )
                        else:
                            result = profiler.runcall(
                                render_task, packet=packet, ctx=ctx, workspace=workspace,
                                out_pool=out_pool, pool_map=pool_map,
                            )
                        writer_q.put(Envelope(op=Op.WRITE_TILE, payload=result))

                    except Exception as exc:
                        should_continue = _route_stage_error(
                            status_q=status_q,
                            packet=packet,
                            section="RENDER",
                            exc=exc,
                        )
                        if not should_continue:
                            break

                case _:
                    continue
    finally:
        if profiler is not None:
            write_profile(profiler, multiprocessing.current_process().name)


def writer_loop(
        write_q: Queue, status_q: Queue, shm_name: str, out_pool: SharedMemoryPool,
) -> None:
    """Run the persistent writer process launched by PipelineRuntime.

    Consume ``WRITE_TILE`` packets, synchronize the writer context, call
    ``write_task()`` and emit ``TILE_WRITTEN``. On ``JOB_DONE``, close the
    matching output context and emit ``TILES_FINALIZED``; the orchestrator
    then publishes the temporary file. On ``JOB_CANCEL``, clean up matching
    partial output and emit ``WR_ABORT_COMPLETE``. ``SHUTDOWN`` closes local
    resources, removes active temporary output and exits.

    Args:
        write_q: Writer input queue.
        status_q: Status queue for completion and error reporting.
        shm_name: Shared-memory name for the job-context store.
        out_pool: Pipeline-managed output shared-memory pool.
    """
    section = "WRITER"
    shm_store = process_setup(shm_name)
    ctx: Optional[WriterContext] = None
    packet: Optional[Any] = None

    while True:
        envelope: Envelope = write_q.get()
        packet = envelope.payload

        match envelope.op:
            case Op.SHUTDOWN:
                if ctx is not None:
                    ctx.close_local_resources()
                    if ctx.output_path.exists():
                        ctx.output_path.unlink()
                break

            case Op.JOB_CANCEL:
                done_packet: JobDonePacket = packet
                job_id = done_packet.job_id

                print(f"[Writer] Received JOB_CANCEL for job '{job_id}'.")

                if ctx is not None:
                    if ctx.matches_job_id(job_id):
                        print(f"[Writer] Cancelling active job '{job_id}'.")

                        ctx.close_local_resources()

                        try:
                            if ctx.output_path.exists():
                                ctx.output_path.unlink()
                        except Exception as exc:
                            print(
                                f"⚠️ [Writer] Failed to delete cancelled output "
                                f"for job '{job_id}': {exc}"
                            )

                        ctx = None
                    else:
                        # Do not disturb a context belonging to another job.
                        print(
                            f"⚠️ [Writer] JOB_CANCEL for job '{job_id}', but active "
                            f"writer context belongs to another job. Leaving it unchanged."
                        )
                else:
                    # Valid case: rendering may have failed before the writer ever
                    # received a WRITE_TILE and therefore before it acquired a context.
                    print(
                        f"[Writer] No active context for cancelled job '{job_id}'; "
                        "nothing to close."
                    )

                # Cancellation is complete from the writer's point of view whether or
                # not it ever acquired a context for this job.
                print(f"[Writer] Sending WR_ABORT_COMPLETE for job '{job_id}'.")
                status_q.put(
                    Envelope(
                        op=Op.WR_ABORT_COMPLETE,
                        payload=job_id,
                    )
                )
                continue

            case Op.JOB_DONE:
                done_packet: JobDonePacket = packet
                job_id = done_packet.job_id

                print(f"[Writer] Received JOB_DONE for job '{job_id}'.")

                if ctx is None:
                    raise RuntimeError(
                        f"[Writer] JOB_DONE received for job '{job_id}', "
                        "but no writer context is active."
                    )

                if not ctx.matches_job_id(job_id):
                    raise RuntimeError(
                        f"[Writer] JOB_DONE received for job '{job_id}', "
                        "but the active writer context belongs to a different job."
                    )

                ctx.close_local_resources()
                ctx = None

                print(f"[Writer] Sending TILES_FINALIZED for job '{job_id}'.")
                status_q.put(
                    Envelope(
                        op=Op.TILES_FINALIZED,
                        payload=job_id,
                    )
                )
                continue

            case Op.WRITE_TILE:
                try:
                    tile_packet: WriterPacket = packet
                    ctx = _sync_packet_context(ctx=ctx, packet=tile_packet, shm_store=shm_store,
                                               load_ctx=load_writer_job_ctx, err_prefix=section, )
                    if ctx is None:
                        continue

                    write_task(packet=tile_packet, ctx=ctx, out_pool=out_pool)

                    status_q.put(Envelope(op=Op.TILE_WRITTEN,
                                          payload=TileWrittenPacket(job_id=tile_packet.job_id,
                                                                    tile_id=tile_packet.tile_id,
                                                                    ), ))

                except Exception as exc:
                    should_continue = _route_stage_error(
                        status_q=status_q,
                        packet=packet,
                        section=section,
                        exc=exc,
                    )
                    if not should_continue:
                        break

            case _:
                continue



def _load_job_ctx(
        job_id: str, shm_store: JobContextStore, *, role: str,
        loader: Callable[[str], T_CONTEXT], ) -> T_CONTEXT:
    """Load a job-specific context from shared job storage.

    Args:
        job_id: Unique job identifier.
        shm_store: Shared job context store.
        role: Human-readable worker role used in error messages.
        loader: Bound context-loader callable from ``JobContextStore``.

    Returns:
        The requested job context.

    Raises:
        RuntimeError: If the context cannot be loaded.
    """
    try:
        return loader(job_id)
    except Exception as exc:
        raise RuntimeError(
            f"[{role}] Failed to load job context for job '{job_id}': {exc}") from exc


def load_reader_job_ctx(job_id: str, shm_store: JobContextStore) -> ReaderContext:
    """Load reader context for a job.

    Args:
        job_id: Unique job identifier.
        shm_store: Shared job context store.

    Returns:
        Reader context for the requested job.
    """
    return _load_job_ctx(job_id, shm_store, role="READER", loader=shm_store.get_reader_context, )


def load_worker_job_ctx(job_id: str, shm_store: JobContextStore) -> WorkerContext:
    """Load worker context for a job.

    Args:
        job_id: Unique job identifier.
        shm_store: Shared job context store.

    Returns:
        Worker context for the requested job.
    """
    return _load_job_ctx(job_id, shm_store, role="WORKER", loader=shm_store.get_worker_context, )


def load_writer_job_ctx(job_id: str, shm_store: JobContextStore) -> WriterContext:
    """Load writer context for a job.

    Args:
        job_id: Unique job identifier.
        shm_store: Shared job context store.

    Returns:
        Writer context for the requested job.
    """
    return _load_job_ctx(job_id, shm_store, role="WRITER", loader=shm_store.get_writer_context, )
