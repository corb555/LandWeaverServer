"""Coordinate render jobs and tile dispatch within a running server.

``PipelineOrchestrator`` consumes client and worker messages from the
runtime status queue. It resolves queued jobs, prepares render contexts,
initializes output, and uses ``TileDispatcher`` to schedule source reads
and tile rendering. The writer acknowledges completed tiles and finalization.

``PipelineRuntime`` owns worker creation and shared-memory resources;
``RenderSystem`` prepares render engines and contexts. The orchestrator
owns job-level scheduling, progress, cancellation and output publication.
Launching a job dispatches work to existing processes rather than spawning
new ones.
"""

from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from queue import Empty
import time
import math
import traceback
from types import SimpleNamespace
from typing import List, Callable, Optional, TypeAlias, Counter
from landweaverserver.pipeline.worker_contexts import ReaderContext, WorkerContext, WriterContext
import xml.etree.ElementTree as ET

from landweaverserver.common.errors import JobError
from landweaverserver.common.ipc_packets import (Envelope, Op, JobDonePacket, ErrorPacket,
                                                 BlockLoadedPacket, TileWrittenPacket)
from landweaverserver.common.yml_reader import ConfigValidationError
from landweaverserver.contract.protocol import (Severity, ProgressResponse, CompleteResponse,
                                                ErrorResponse, ReportRequest, ReportCompleteResponse)
from landweaverserver.pipeline.io_manager import IOSystem
from landweaverserver.pipeline.job_control import JobControl, JobManifest, ManifestStatus
from landweaverserver.pipeline.pipeline_runtime import PipelineRuntime
from landweaverserver.pipeline.tile_dispatcher import TileDispatcher, DispatchResult
from landweaverserver.render.job_resolver import JobResolver
from landweaverserver.render.render_system import RenderSystem
from landweaverserver.render.render_structure_analyzer import generate_render_structure
from rasterio.windows import Window

EnvelopeHandler: TypeAlias = Callable[[Envelope], None]

# Errors caused by a submitted job/configuration rather than daemon integrity.
# JSONDecodeError is a ValueError; FileNotFoundError and IOError are OSError.
JOB_PREPARATION_ERRORS = (ValueError, OSError, ET.ParseError, ConfigValidationError, JobError,)


def dbg(msg, id):
    pass


class PipelineOrchestrator:
    """Manage queued requests and the lifecycle of one active render job.

    The event loop routes status envelopes to handlers. Job preparation errors
    reject a request without stopping the daemon; fatal pipeline errors trigger
    runtime shutdown. Successful jobs are published only after the writer
    acknowledges finalization. Cancellation waits for writer cleanup before
    starting another queued job.

    Args:
        pipeline_runtime: Runtime owning worker processes, IPC and shared memory.
        io_system: Raster I/O service used to initialize output.
        render_system: Service used to load configuration and prepare render
            engines and job contexts.
        idle_timeout: Status-queue inactivity threshold in seconds for shutdown.
    """
    def __init__(
            self, pipeline_runtime: PipelineRuntime, io_system: IOSystem,
            render_system: RenderSystem, idle_timeout
    ) -> None:

        self.idle_start_ts = None
        self.idle_timeout = idle_timeout
        self.previous_ts = None
        self.last_progress_pulse = 0.0
        self.pending_jobs: List[dict] = []

        self.runtime = pipeline_runtime
        self.render_system = render_system
        self.io_system = io_system

        self.dispatcher = TileDispatcher(runtime=self.runtime, max_in_flight=10)
        self.resolver = JobResolver(config_loader=lambda p: self.render_system.load(p),
                                    render_system=self.render_system)
        self.stats = JobTelemetry()
        self.job_control: JobControl = JobControl()
        self.cancelling_job_id: Optional[str] = None

        # Operation dispatch table
        self._op_dispatch_tbl: dict[Op, EnvelopeHandler] = {
            Op.JOB_REQUEST: self._handle_job_request,
            Op.REPORT_REQUEST: self._handle_report_request,
            Op.BLOCK_LOADED: self._handle_block_loaded,
            Op.TILE_WRITTEN: self._handle_tile_written,
            Op.TILES_FINALIZED: self._handle_job_finalized, Op.ERROR: self._handle_error,
            Op.WR_ABORT_COMPLETE: self._handle_wr_abort, Op.SHUTDOWN: self._initiate_shutdown,
        }

        self.running = True

    def loop(self) -> None:
        """Run the orchestrator's status-queue event loop.

        Accept and dispatch incoming envelopes, update telemetry, and periodically
        send progress to the client. Queue inactivity beyond the configured timeout,
        keyboard interruption or an unexpected orchestration failure triggers
        shutdown. Process creation is delegated to ``PipelineRuntime.start()``.
        """
        while self.running:
            try:
                # 1.  GET A MESSAGE
                try:
                    if self.idle_start_ts is None:
                        self.idle_start_ts = time.perf_counter()
                    envelope: Envelope = self.runtime.status_q.get(timeout=0.05)
                    self.idle_start_ts = None  # Got a message, clear idle time stamp
                except Empty:
                    # timeout on empty q
                    if self.idle_start_ts is not None:
                        idle_seconds = time.perf_counter() - self.idle_start_ts
                        if idle_seconds > self.idle_timeout:
                            # SHUTDOWN IF WE ARE IDLE TOO LONG
                            self._initiate_shutdown(f"Idle Timeout - Shutting down")
                            # Exit the loop
                            break
                    # Send progress to client periodically
                    self._pulse_client_progress()
                    continue

                # 2.  DISPATCH MSG TO ITS OP HANDLER
                self.update_telemetry(envelope.op)
                if not self._accept_envelope(envelope):
                    continue
                handler = self._op_dispatch_tbl.get(envelope.op, self._handle_unknown_op)
                handler(envelope)
                self._pulse_client_progress()

            except KeyboardInterrupt:
                print("\n🛑 [Orchestrator] User initiated shutdown (Ctrl+C)")
                self._initiate_shutdown("User Interruption")
                break

            except Exception as e:
                # Something went wrong in the Orchestrator  itself.
                print(f"\n [Orchestrator] CRITICAL ORCHESTRATOR FAILURE")
                traceback.print_exc()

                #  Notify the Client
                self.send_client_error(request_id=None, severity=Severity.FATAL,
                                       message=f"Render Pipeline Error. Shutting Down: {str(e)}", )

                # C. Resource Reclamation
                self._initiate_shutdown(f"System Error: {e}")

                # D. Exit the loop
                break

    def _accept_envelope(self, envelope: Envelope) -> bool:
        """Validate an incoming packet against the current job lifecycle.

        System shutdown and new job requests are not associated with an active job.
        Fatal worker errors are always processed because they indicate potentially
        unsafe daemon state, even when the originating job has already ended.
        The writer abort acknowledgement is valid only for the job being cancelled.
        All other job-scoped packets require an active, non-cancelling job match.

        Args:
            envelope: Incoming pipeline message.

        Returns:
            Whether the message may be dispatched to its handler.
        """
        op = envelope.op
        if op in (Op.JOB_REQUEST, Op.REPORT_REQUEST, Op.SHUTDOWN):
            return True

        if op == Op.ERROR and envelope.payload.severity == Severity.FATAL:
            return True

        job_id = self._envelope_job_id(envelope)
        if op == Op.WR_ABORT_COMPLETE:
            accepted = (self.cancelling_job_id is not None
                        and job_id == self.cancelling_job_id
                        and self.job_control.busy
                        and job_id == self.job_control.job_id)
        elif op in (Op.BLOCK_LOADED, Op.TILE_WRITTEN, Op.TILES_FINALIZED, Op.ERROR):
            accepted = self.valid_job_id(job_id)
        else:
            # Unknown operations remain protocol errors; never silently discard.
            return True

        if not accepted:
            self.stats.bad_job_ids += 1
            print(f"[Orchestrator] Ignoring stale {op.name} for job {job_id!r}; "
                  f"active={self.job_control.job_id!r}, "
                  f"cancelling={self.cancelling_job_id!r}.")
        return accepted

    @staticmethod
    def _envelope_job_id(envelope: Envelope) -> Optional[str]:
        """Extract the job ID from typed packets or bare-ID acknowledgements."""
        payload = envelope.payload
        return payload if isinstance(payload, str) else getattr(payload, "job_id", None)

    def _handle_report_request(self, envelope: Envelope) -> None:
        """Return the real structural report without entering the raster job lifecycle.

        This path loads and validates the requested render configuration, then
        builds a metadata-only JSON summary. It does not create a render job,
        dispatch workers, allocate shared memory, or open raster data.

        Args:
            envelope: Validated request from the client socket proxy.
        """
        payload = envelope.payload
        request_id = payload.get("request_id")
        try:
            request = ReportRequest.from_dict(payload["params"])
            server_config_dir = Path("config").resolve()
            client_config_dir = Path(request.config_dir).expanduser().resolve(strict=False)
            if client_config_dir != server_config_dir:
                raise ValueError(
                    "Client/server render configuration directory mismatch. "
                    f"Client: {client_config_dir}; server: {server_config_dir}.")

            config_path = (server_config_dir / request.config_file).resolve(strict=False)
            render_config = self.render_system.load(config_path)
            report = generate_render_structure(render_config)
            response = ReportCompleteResponse(request_id=request_id, report=report)
        except JOB_PREPARATION_ERRORS as exc:
            self.send_client_error(request_id=request_id, severity=Severity.CANCEL,
                                   message=f"Report request rejected: {exc}")
            return
        except Exception as exc:
            self.send_client_error(request_id=request_id, severity=Severity.CANCEL,
                                   message=f"Report generation failed: {exc}")
            return

        self._send_client(response.to_dict())

    def _handle_job_request(self, envelope: Envelope) -> None:
        """Queue a new job request. Start it immediately if we are idle."""
        data = envelope.payload

        # Queue job
        self.pending_jobs.append(data)

        # Immediately run it if we're not busy.
        if not self.job_control.busy and self.cancelling_job_id is None:
            self._start_next_job()
        else:
            # Notify client that the job is queued
            print(f"[Orchestrator] Busy. Queueing Job. Job Control Busy is {self.job_control.busy}. cancelling_job_id= "
                  f" {self.cancelling_job_id}")
            self.send_client_error(request_id=data["request_id"], severity=Severity.WARNING,
                                   message="Request is queued", )

    def _start_next_job(self) -> None:
        """
        Start the next valid queued job.

        Walk queued requests until one launches asynchronous pipeline work or the
        queue is exhausted.

        Control-flow rule:

        - ``continue`` when the current request has reached a terminal state without
          launching pipeline work, such as a preparation error or a cached/current
          output. The request is complete, so this method must immediately examine
          the next queued request.

        - ``return`` only after a job has actually been launched, or when job
          cancellation is already in progress. A launched job completes
          asynchronously, and its completion/cancellation handler is responsible
          for calling ``_start_next_job()`` again.

        Returning after a non-launched request can strand later queued jobs because
        no asynchronous completion event will occur to restart queue processing.

        If the queue is exhausted without launching a job, simply return to the
        daemon's idle state.
        """
        if self.cancelling_job_id is not None:
            return

        while self.pending_jobs:
            # Grab next job
            json_job_req = self.pending_jobs.pop(0)
            # Identity remains in the queued request until its manifest is initialized.
            request_id = json_job_req["request_id"]
            job_manifest = None

            try:
                job_manifest = self.resolver.init_job_manifest(json_job_req)
                self._prepare_manifest(job_manifest, json_job_req)
                if job_manifest.manifest_status != ManifestStatus.READY:
                    raise ValueError("Job manifest was not READY after resolution.")

                # Engine initialization is still job preparation: no output has
                # been created and no tile work has been dispatched yet.
                if not job_manifest.reuse_output:
                    self.render_system.init_render_engines(
                        job_manifest.render_cfg, job_manifest.resources, self.runtime,
                    )
                    # Context construction loads theme metadata and can reject
                    # invalid configuration. Do this before creating output or
                    # publishing any job state to workers.
                    reader_ctx, worker_ctx, writer_ctx = (
                        self.render_system.prepare_job_contexts(job_manifest)
                    )

            except JOB_PREPARATION_ERRORS as exc:
                # Reject this request; the daemon itself remains healthy.
                message, report = self._format_job_error(exc)

                print(f"[Orchestrator] Request {request_id} rejected: {message}")
                if report:
                    print(f"[Orchestrator] REPORT:\n[{report}]")

                self.send_client_error(request_id=(job_manifest.request_id if job_manifest else request_id),
                                       severity=Severity.CANCEL, message=message,
                                       report=report or None, )
                continue

            if job_manifest.reuse_output:
                print(f"[Orchestrator]   - Job {job_manifest.job_id} up to date - reuse output")
                self.send_client_complete(job_manifest.request_id, job_manifest.final_out_path, )
                continue

            # Launch is deliberately outside the preparation-error handler:
            # it creates output and begins dispatching worker tasks. A failure
            # here requires runtime cleanup, not simple request rejection.
            self._launch_job(job_manifest, reader_ctx, worker_ctx, writer_ctx)
            return

    def _prepare_manifest(self, job_manifest: JobManifest, json_job_req: dict) -> None:
        """Resolve the existing manifest and verify runtime resource compatibility.

        Args:
            job_manifest: Manifest initialized by JobResolver.
            json_job_req: Dequeued render request dictionary.
        """
        self.resolver.resolve_job_manifest(job_manifest, json_job_req)

        # Verify Engine has the required sources for this job - raises Exception.
        self._verify_required_sources(job_manifest)

        # Verify render references - raises Exception.
        # TODO self._validate_render_references()

    def _launch_job(
            self, job_manifest: JobManifest, reader_ctx: ReaderContext,
            worker_ctx: WorkerContext, writer_ctx: WriterContext,
    ) -> bool:
        """Initialize output and dispatch a prepared job to existing workers.

        Synchronize the regional cache, create temporary output, establish job
        control, publish stage contexts, and initialize and prime the dispatcher.
        This method launches tile work, not operating-system processes.

        Args:
            job_manifest: Resolved manifest for the job.
            reader_ctx: Prepared reader context.
            worker_ctx: Prepared renderer context with validated theme metadata.
            writer_ctx: Prepared writer context.

        Returns:
            True after the pipeline has been primed.
        """
        job_id = job_manifest.job_id
        self.showtime("Launch Job.  Time since last: ")

        # Reset cache if job is for a different region
        self.runtime.sync_to_geography(job_manifest.region_id)
        self.showtime("render system done")

        # Initialize output file
        self._unlink_file_if_exists(job_manifest.temp_out_path)
        self.io_system.initialize_physical_output(job_manifest.temp_out_path,
                                                  job_manifest.profile, )

        # Reset telemetry
        if hasattr(self.runtime, "registry"):
            self.runtime.registry.start_session()

        # Initialize job control
        win_list = self._generate_job_windows(job_manifest)
        self.job_control = JobControl(manifest=job_manifest, total_tiles=len(win_list), )

        # Publish context to workers
        self.runtime.update_context(job_id=job_id, reader_data=reader_ctx, worker_data=worker_ctx,
                                    writer_data=writer_ctx, )
        self.showtime("Job Context published")

        # Initialize Dispatcher
        self.dispatcher.initialize_job(job_manifest, win_list)

        # Prime the pipeline
        candidates = self.dispatcher.get_priming_list(job_id)

        for result in candidates:
            for read_env in result.read_packets:
                self.send_to_worker("reader_q", read_env)

            if result.render_packet:
                self.send_to_worker("worker_q",
                                    Envelope(op=Op.RENDER_TILE, payload=result.render_packet), )

        self.showtime("pipeline primed")
        return True

    def _handle_job_finalized(self, envelope: Envelope) -> None:
        """
        Render Complete
        Publish the finalized temp file and notify the client.
        """
        if not self.valid_job_id(self._envelope_job_id(envelope)):
            return

        try:
            # Publish temp -> final atomically after writer flush/close completes
            self.job_control.temp_out_path.replace(self.job_control.final_out_path)
        except Exception as exc:
            print(f"❌ [Orchestrator] Failed to publish temp output "
                  f"'{self.job_control.temp_out_path}' -> '{self.job_control.final_out_path}': "
                  f"{exc}")
            self._unlink_file_if_exists(self.job_control.temp_out_path)
            self.send_client_error(request_id=self.job_control.manifest.request_id, severity=Severity.FATAL,
                                   message=f"publish failure: {exc}", )
            self.job_control.clear_job()
            self._start_next_job()
            return

        duration = self.job_control.elapsed
        total_tiles = self.job_control.total_tiles
        # Wall-clock pipeline throughput, not individual renderer CPU time.
        milliseconds_per_second = 1000.0
        per_tile = (f"{duration * milliseconds_per_second / total_tiles:.2f} ms/tile"
                    if total_tiles > 0 else "N/A (no tiles)")
        print(f"[Orchestrator] ✅ JOB COMPLETE FOR '{self.job_control.job_id}' "
              f"| Tiles: {total_tiles} | Elapsed: {duration:.3f} s "
              f"| Average: {per_tile} (wall clock)")

        self.send_client_complete(self.job_control.manifest.request_id, self.job_control.final_out_path)
        self.showtime(f"JOB {self.job_control.job_id} COMPLETE")

        # CACHE stats
        self._print_cache_analysis()
        self.job_control.clear_job()
        self._start_next_job()

    # ---------- Client Response Helpers ----------

    def send_client_error(
            self, request_id: str | None, message: str, severity: Severity = Severity.FATAL,
            report: Optional[str] = None, ) -> None:
        """Send a formatted error or warning notification to the client proxy."""
        self._send_client(ErrorResponse(request_id=request_id, severity=Severity(severity),
                                        message=message, report=report).to_dict())

    def send_client_complete(self, request_id: str, path: Path | str) -> None:
        """Notify the client that the output is ready."""
        self._send_client(CompleteResponse(request_id=request_id, path=str(path)).to_dict())

    def send_client_progress(self, request_id: str, progress: float, remaining:int, message: str = "") -> None:
        """Send a rendering progress update to the client."""
        self._send_client(ProgressResponse(request_id=request_id, progress=progress,remaining=remaining,
                                          message=message).to_dict())

    def _send_client(self, payload: dict) -> None:
        """Route response packets to the runtime response queue."""
        self.runtime.response_q.put(payload)


    @staticmethod
    def _format_job_error(exc: Exception) -> tuple[str, str]:
        """Return a concise client message and a detailed diagnostic report."""
        message = str(exc).strip() or exc.__class__.__name__

        if not isinstance(exc, ConfigValidationError):
            print("[Orchestrator] format error: not ConfigValidationError")
            return message, ""

        validation_messages = getattr(exc, "validation_messages", None)
        if not validation_messages:
            print("[Orchestrator] format error: no validation messages")
            return message, ""

        print(f"[Orchestrator] validation\n '{validation_messages}")

        report_lines: list[str] = []

        config_path = getattr(exc, "config_path", None)
        if config_path:
            report_lines.append(f"File: {config_path}")
            report_lines.append("")

        for item in validation_messages:
            section = getattr(item, "section", None)
            location = getattr(item, "location", None)
            detail_message = getattr(item, "message", None)
            suggestion = getattr(item, "suggestion", None)
            details = getattr(item, "details", None)

            heading_parts = [str(part).strip() for part in (section, location) if
                             part is not None and str(part).strip()]

            if heading_parts:
                report_lines.append(" / ".join(heading_parts))

            if detail_message:
                report_lines.append(str(detail_message).strip())

            if suggestion:
                report_lines.append(f"Suggestion: {str(suggestion).strip()}")

            if details:
                report_lines.append(str(details).strip())

            report_lines.append("")

        report = "\n".join(report_lines).strip()
        return message, report


    # ---------------------------------------------

    def _handle_block_loaded(self, envelope: Envelope) -> None:
        """Advance a tile after one block finishes loading."""
        packet: BlockLoadedPacket = envelope.payload
        if not self.valid_job_id(packet.job_id):
            return

        render_packet = self.dispatcher.on_source_block_loaded(packet.job_id, packet.tile_id,
                                                               packet.read_duration, )
        if render_packet is not None:
            self.send_to_worker("worker_q", Envelope(op=Op.RENDER_TILE, payload=render_packet), )

    def _handle_tile_written(self, envelope: Envelope) -> None:
        """Release tile resources via the dispatcher and advance job progress."""
        packet: TileWrittenPacket = envelope.payload
        if not self.valid_job_id(packet.job_id):
            return
        if True:
            dbg(f" >>> [RECV] Q: {"status":8} | OP: {envelope.op.name:15} | TILE: "
                f"{packet.tile_id:<5} | "
                f"JOB: {packet.job_id}"
                f" [STATE] In-Flight: {"":<3} | Pending Jobs: {"":<2} | "
                f"Progress: ", packet.tile_id)

        if not self.dispatcher.on_tile_written(packet.tile_id):
            return

        is_complete = self.job_control.mark_tile_written()
        if is_complete:
            self._finalize_job()
            return

        dispatch_result: DispatchResult = self.dispatcher.dispatch_next_tile(
            self.job_control.job_id)
        if dispatch_result.tile_id is None:
            return

        for env in dispatch_result.read_packets:
            self.send_to_worker("reader_q", env)

        if dispatch_result.render_packet is not None:
            self.send_to_worker("worker_q", Envelope(op=Op.RENDER_TILE,
                                                     payload=dispatch_result.render_packet), )

    def _handle_job_cancel(self, envelope: Envelope) -> None:
        """Reserved client-cancel entry point; not currently registered."""
        job_id = self._envelope_job_id(envelope)
        if self.valid_job_id(job_id):
            self._begin_job_cancel(job_id)

    def _begin_job_cancel(self, job_id: str) -> None:
        """Begin cancellation and wait for the writer cleanup acknowledgement."""
        print(f"[Orchestrator] Job Cancel : {job_id}")
        if self.cancelling_job_id is not None:
            print(f"[Orchestrator] Already in cancel state. No action.")
            return

        if not self.job_control.busy:
            print(f"⚠️ [Orchestrator] ERROR NOT in cancel state.")
            return

        if self.job_control.job_id != job_id:
            print(f"⚠️ [Orchestrator] ID mismatch. New job ID : {job_id}. Control Job ID : {self.job_control.job_id}")
            return

        print(f"[Orchestrator] Begin cancellation of Job : {job_id}")

        self.cancelling_job_id = job_id

        # Invalidate queued/in-flight worker work for this job.
        self.runtime.cancel_active_job()

        # Reclaim dispatcher-owned shared-memory references.
        self.dispatcher.abort_job()

        # Writer owns output cleanup. JobControl remains active until its ACK.
        packet = JobDonePacket(job_id=job_id)
        print("[Orchestrator] Sending CANCEL to writer_q.")
        self.send_to_worker("writer_q", Envelope(op=Op.JOB_CANCEL, payload=packet), )

    def _handle_error(self, envelope: Envelope) -> None:
        """Handle current-job errors and system-fatal errors safely."""
        payload: ErrorPacket = envelope.payload
        sev = Severity(payload.severity)
        job_id = payload.job_id

        # A fatal worker failure may arrive after its job was cancelled. Never
        # hide it behind job ID filtering: continuing the daemon is unsafe.
        if sev != Severity.FATAL and not self.valid_job_id(job_id):
            return

        manifest = self.job_control.manifest
        request_id = (manifest.request_id if manifest is not None
                      and job_id == manifest.job_id else None)

        print(f"[Orchestrator] Received: Sev: {sev} From: {payload.section} "
              f"Job: '{job_id}' Error: {payload.message}")
        self.send_client_error(
            request_id=request_id,
            severity=sev,
            message=f"{payload.section} {sev.name.lower()}: {payload.message}",
        )

        if sev == Severity.WARNING:
            return
        if sev == Severity.CANCEL:
            self._begin_job_cancel(job_id)
            return
        if sev == Severity.FATAL:
            print("[Orchestrator] FATAL ERROR: Initiating system shutdown.")
            self._initiate_shutdown("FATAL ERROR: Initiating system shutdown.")
            return

        raise RuntimeError(f"Unknown pipeline error severity: {sev!r}")

    def _handle_wr_abort(self, envelope: Envelope) -> None:
        """Complete cancellation after the writer acknowledges output cleanup.

        Ignore acknowledgements that do not match the cancelling active job.
        Remove any remaining temporary output, clear job state and resume queued
        request processing.

        Args:
            envelope: Writer abort-completion envelope.
        """
        job_id = self._envelope_job_id(envelope)
        if (self.cancelling_job_id is None
                or job_id != self.cancelling_job_id
                or not self.job_control.busy
                or job_id != self.job_control.job_id):
            return

        print(f"✅ [Orchestrator] Writer cleanup complete for cancelled job '{job_id}'.")

        # Safety cleanup: output may have been initialized before writer ever
        # acquired a WriterContext.
        self._unlink_file_if_exists(self.job_control.temp_out_path)

        self.cancelling_job_id = None
        self.job_control.clear_job()
        self._start_next_job()

    def valid_job_id(self, job_id: Optional[str]) -> bool:
        """Accept only the current active job outside cancellation."""
        return (job_id is not None
                and self.cancelling_job_id is None
                and self.job_control.manifest is not None
                and job_id == self.job_control.job_id)

    def _initiate_shutdown(self, reason: str) -> None:
        """Initiate daemon shutdown and delegate runtime teardown."""
        print(f"\n[Orchestrator] Shutdown Initiated: {reason}")
        self.running = False
        try:
            self.runtime.stop()
        except Exception as exc:
            print(f"   ⚠️ Runtime stop error: {exc}")


    def showtime(self, msg):
        wall_start = datetime.now()
        start_ts = wall_start.strftime("%H:%M:%S.%f")[:-3]
        if self.previous_ts is None:
            print(f"[Orchestrator] {start_ts} {msg}")
        else:
            print(f"[Orchestrator] {start_ts} {msg}. Elapsed: {wall_start - self.previous_ts}")
        self.previous_ts = wall_start

    def _handle_unknown_op(self, envelope: Envelope) -> None:
        """Fallback handler for unregistered OpCodes."""
        self.stats.unknown_ops += 1
        print(f"⚠️ [Orchestrator] ERROR: Unknown OpCode: {envelope.op}")
        self._initiate_shutdown(" ")

    def _print_cache_analysis(self):
        """Report shared-memory cache occupancy and peak transit-slot pressure."""
        stats = self.runtime.registry.get_telemetry()

        hwm = stats['transit_hwm']
        limit = stats['transit_max']
        transit_utilization = (hwm / limit * 100) if limit > 0 else 0

        print(f"---  SHM CAPACITY REPORT ---")
        print(f"Static Cache:    {stats['static_used']}/{stats['static_total']} slots used.")
        print(f"Transit Highway: {hwm}/{limit} peak slots used ({transit_utilization:.1f}% "
              f"pressure).")

        print(f"\nAnalysis (Partition Tuning):")

        # RULE 1: Transit is potentially over-provisioned
        if transit_utilization < 30 and stats['static_used'] == stats['static_total']:
            suggested_extra_static = limit - (hwm + 5)  # Keep a small safety buffer of 5
            print(f"    Optimization: Transit potentially overprovisioned for this run.")
            print(f"     Your peak transit load was {hwm} slots.")
            print(f"     You could decrease 'transit_buffer_factor' for this run.")

        # RULE 2: Transit is near-death (Deadlock risk)
        elif transit_utilization > 90:
            print(f"  🛑 Critical: TRANSIT HIGHWAY SATURATED.")
            print(f"     Peak usage {hwm} is too close to limit {limit}.")
            print(f"     Danger of pipeline deadlock! Increase 'transit_buffer_factor' or increase "
                  f"'input_slots'.")

        # RULE 3: Balanced
        else:
            print(f"  ✅ Healthy: Transit highway has sufficient headroom.")

        # RULE 4: Static Cache too small for  region
        if stats['static_used'] == stats['static_total'] and stats['misses'] > stats[
            'static_total']:
            print(f"  💡 Notice: Region is larger than Static Cache. Consider increasing "
                  f"'input_slots' to fit the whole run in RAM.")

    @staticmethod
    def _generate_job_windows(manifest: JobManifest) -> List[Window]:
        """Calculates global windows using a uniform 256x256 grid."""

        if manifest.envelope is not None:
            # Use the existing preview envelope
            target_env = manifest.envelope
        else:
            # FULL RENDER: Create a virtual envelope covering the entire anchor
            meta = manifest.source_metadata[manifest.resources.anchor_key]
            target_env = Window(0, 0, meta['width'], meta['height'])

        tiles = []
        # Step by 256 pixels across the target area
        for r in range(int(target_env.row_off), int(target_env.row_off + target_env.height), 256):
            for c in range(int(target_env.col_off), int(target_env.col_off + target_env.width),
                           256):
                # Calculate width/height, ensuring we don't go out of bounds
                w = min(256, int(target_env.col_off + target_env.width) - c)
                h = min(256, int(target_env.row_off + target_env.height) - r)
                tiles.append(Window(c, r, w, h))

        return tiles

    def send_to_worker(self, queue_attr: str, envelope: Envelope) -> None:
        """Dispatch an IPC envelope to an existing stage queue.

        Report missing queues and initiate shutdown on IPC failure while running.
        This method neither creates processes nor assigns work to a specific worker.

        Args:
            queue_attr: Runtime attribute naming the target queue.
            envelope: Message to enqueue.
        """
        # 1.  QUEUE LOOKUP
        queue = getattr(self.runtime, queue_attr, None)
        if queue is None:
            print(f"⚠️ [Orchestrator] Error: Target queue '{queue_attr}' is not initialized.")
            return

        # 2.  'PUT'
        try:
            queue.put(envelope)
        except (OSError, ValueError, BrokenPipeError) as e:
            # This happens if the queue was closed by another process
            # or the system is halfway through a shutdown.
            print(f"❌ [Orchestrator] IPC error. Cannot send to {queue_attr}: {e}")
            # If the system is in running state, this is a fatal  error
            if self.running:
                self._initiate_shutdown(f"IPC Channel {queue_attr} collapsed.")
            return

        # 3. DEFENSIVE METADATA EXTRACTION
        # We must assume self.job_control or envelope.payload could be None
        # during edge-case state transitions (like a shutdown).
        payload = envelope.payload
        tile_id = getattr(payload, 'tile_id', '-')

        # Safe Job ID fallback
        job_id = "N/A"
        if payload and hasattr(payload, 'job_id'):
            job_id = payload.job_id
        elif self.job_control:
            job_id = self.job_control.job_id

        # 4. SAFE STATE CAPTURE
        pending_jobs = len(self.pending_jobs)
        in_flight = len(self.dispatcher.active_tiles) if self.dispatcher else 0

        # Calculate progress only if job_control is active
        if self.job_control:
            prog_str = f"{self.job_control.tiles_written}/{self.job_control.total_tiles}"
        else:
            prog_str = "IDLE"

        # 5. VISIBILITY (Using the existing dbg helper)
        dbg(f" >>> [SEND] Q: {queue_attr:8} | OP: {envelope.op.name:15} | TILE: {tile_id:<5} | "
            f"JOB: {job_id:10} | "
            f"[STATE] In-Flight: {in_flight:<3} | Pending: {pending_jobs:<2} | "
            f"Progress: {prog_str}", tile_id)

    @staticmethod
    def _build_temp_output_path(final_path: Path, job_id: str) -> Path:
        """Return a temp output path in the same directory as the final output."""
        return final_path.with_name(f"{final_path.stem}.{job_id}.tmp{final_path.suffix}")

    @staticmethod
    def _unlink_file_if_exists(path: Optional[Path]) -> None:
        """Best-effort unlink."""
        if path is None:
            return
        try:
            if path.exists():
                path.unlink()
        except Exception as exc:
            print(f"⚠️ [Orchestrator] Failed to unlink temp file '{path}': {exc}")

    def _finalize_job(self) -> None:
        """Begin successful job finalization by asking the writer to flush and close."""
        if not self.job_control.busy:
            raise ValueError("[Orchestrator] Finalize Job but no job is active")

        packet = JobDonePacket(job_id=self.job_control.job_id)
        self.send_to_worker('writer_q', Envelope(op=Op.JOB_DONE, payload=packet))

    def update_telemetry(self, op):
        """Record an incoming operation and invoke the telemetry report hook.

        Args:
            op: Operation code from the incoming envelope.
        """
        self.stats.last_op = op
        self.stats.op_counts[op] += 1
        self.stats.print_report(orchestrator=self, interval=1.0)

    def _pulse_client_progress(self) -> None:
        """Send render progress and estimated remaining whole seconds.

        A remaining value of -1 indicates that throughput is not yet known.
        The estimate covers tile processing, not writer finalization.
        """
        if not self.job_control.busy or self.cancelling_job_id is not None:
            return

        now = time.perf_counter()
        if now - self.last_progress_pulse < 5:
            return

        job = self.job_control

        # Calculate float percentage and clamp to a visible minimum.
        raw_pct = (job.tiles_written / job.total_tiles) * 100.0 if job.total_tiles > 0 else 0.0
        pct = round(min(99.99, max(0.01, raw_pct)), 2)

        # Estimate remaining time from actual completed-tile throughput.
        tiles_remaining = max(0, job.total_tiles - job.tiles_written)
        elapsed = job.elapsed
        if tiles_remaining == 0:
            remaining = 0
        elif job.tiles_written > 0 and math.isfinite(elapsed) and elapsed > 0:
            remaining = math.ceil(tiles_remaining * elapsed / job.tiles_written)
        else:
            remaining = -1  # ETA unavailable until at least one tile is written.

        self.send_client_progress(request_id=job.manifest.request_id, progress=pct, remaining=remaining)
        self.last_progress_pulse = now

    def _verify_required_sources(self, job_manifest) -> None:
        """Verify that all sources required by the render are available.

        Args:
            job_manifest: Resolved manifest for the pending job.

        Raises:
            Exception if not all required sources are available
        """
        job_id = job_manifest.job_id

        required_sources = set(job_manifest.resources.sources.keys())
        allocated_pools = set(self.runtime.pool_map.keys())

        if required_sources.issubset(allocated_pools):
            return

        missing = required_sources - allocated_pools
        missing_sorted = ", ".join(sorted(missing))

        error_msg = (f"Job: {job_id} - Missing source configuration\n"
                     f"This render requires source(s) that are not available in the current "
                     f"LandWeaver Server configuration.\n"
                     f"       Missing: {missing_sorted}\n\n"
                     f"To fix this, add the missing source(s) to \n'config/land_weaver_settings.yml' under \n"
                     f"'source_specs', then restart LandWeaver Server.")
        raise ValueError(f"⚠️ {error_msg}")

@dataclass
class JobTelemetry:
    """Hold diagnostic counters and timing fields for pipeline activity.

    The orchestrator records operation counts and rejected job identifiers.
    ``reset()`` resets job-specific timing and dependency tracking; operation
    counters are not cleared by that method. ``print_report()`` is currently
    a no-op diagnostic hook.
    """
    job_id: str = "IDLE"
    start_time: float = 0.0
    last_report_time: float = 0.0
    total_tiles: int = 0
    tiles_written: int = 0
    op_counts: Counter = field(default_factory=Counter)
    last_op: Op = Op.TILES_FINALIZED
    unknown_ops: int = 0
    bad_job_ids: int = 0
    pending_dependencies: dict[int, int] = field(default_factory=dict)

    def reset(self, job_id: str, total_tiles: int) -> None:
        """Reset telemetry for a newly started job."""
        self.job_id = job_id
        self.total_tiles = total_tiles
        self.tiles_written = 0
        self.start_time = time.perf_counter()
        self.last_report_time = 0.0
        self.pending_dependencies.clear()

    def print_report(
            self, *, orchestrator: "PipelineOrchestrator", interval: float = 5.0, ) -> None:
        """Provide a placeholder hook for throttled runtime diagnostics.

        The current implementation returns without producing a report.

        Args:
            orchestrator: Orchestrator supplying runtime and job state.
            interval: Intended minimum interval between reports, in seconds.
        """
        return
