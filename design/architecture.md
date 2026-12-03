
# LandWeaverServer Architecture Overview

**LandWeaverServer** is a high-performance background service for multi-layer spatial compositing. A separate 
client manages render settings and notifies the Server over a Unix domain socket whenever a new render job is needed and displays
the rendered output.
The server receives and queues render job requests and manages the rendering pipeline. 

The client and server run on the same machine and share access to configuration, source rasters, and rendered output. Communication 
uses Unix domain sockets, while raster I/O uses local storage.

This is a deliberate choice to support high throughput and subsecond previews. A render job may depend on a dozen large source 
files; local access avoids network latency, transfer overhead, and file synchronization complexity. The separate daemon  
provides process isolation, persistent workers, and reusable caches without requiring a distributed system.


## Design Detail Documents

* [Shared Memory and Tile Buffers](shared_memory_architecture.md) - describes pools, context storage, and resource lifecycle
* [Client Messaging](client_messaging.md) - describes client messages 
* [Messaging](messaging.md) - describes  internal messages
* [Error Handling](error_handling.md) - Describes error handling and lifecycle
* [System_Resources](system_resources.md) - Describes system resources including shared memory, queues, and worker processes.

## System Overview

The Server has two major subsystems:

### Pipeline System

The Pipeline Orchestrator owns request scheduling, job lifecycle, message dispatch, and a `TileDispatcher`. It receives an existing `PipelineRuntime`, `IOSystem`, and `RenderSystem`; runtime allocation and process creation are delegated rather than implemented by the Orchestrator itself.

* **Persistent processes:** The architecture uses Reader, Renderer, and Writer processes.
* **In-place shared-memory processing:** Raster stages access shared slots through NumPy views instead of transferring raster arrays in work packets. Input blocks remain unchanged downstream by policy; working and output storage can be modified. The pool exposes writable views and copying write helpers, so these modules do not establish an end-to-end absence of copies.
* **Per-job configuration:** The Orchestrator calls `init_render_engines()` for each job requiring rendering, then obtains and publishes Reader, Renderer, and Writer contexts. 
* **Cache context:** Launch calls `runtime.sync_to_geography(manifest.region_id)`. The registry itself does not inspect filenames or timestamps. 

### Rendering System

#### Compositing 

The **RenderSystem** is driven by a user configured compositing sequence:

* **Data Sources:** Ingest configured raster sources (DEM, Precipitation, Forest Height, Lithology) and
  define custom transformation policies.
* **Logical Blending:** A library of atomic operations including `blend_surfaces`, `alpha_over`, and
  `blend_buffers` for sophisticated transitions.
* **Programmable Shading:** Multiplicative hillshade logic with highlight/shadow protection logic to
  preserve color vibrancy and "clean" midtones in topographic relief.

Raster I/O is window-based; rendering operates on tile arrays.

The Pipeline runs the following stages using behavior supplied by the **RenderSystem**:

* **Reader** — reads input tiles.
* **Renderer** — renders tiles.
* **Writer** — writes output tiles.

A render process does not  know  the details of the Pipeline’s orchestration logic, cache management, or process supervision. 
All of the information it needs is provided through the queue **work packet** it receives and a shared-memory **job context**.

The  _Renderer_ is driven  by LandWeaver settings in the **job context** and is composed of several rendering 
engines with feature libraries, including:

- `factor_engine`
- `compositing_engine`
- `noise_engine`
- `surface_engine`

The engines provide orchestration and call functions from their libraries. 
For example, the `compositing_engine` may run functions from the `compositing library` such as:

- `create_buffer`
- `lerp`
- `multiply`
- `alpha_over`
- `apply_zonal_gradient`
- `output_buffer`

## Pipeline Operation

The system uses a message-driven pipeline in which compact **work packets** are combined with shared-memory **job context** 
to avoid large IPC payloads.

### Throughput

The Server is designed for high throughput. It uses multiple processes for disk reads and tile rendering, with queues carrying work 
packets and shared-memory holding tile data and job context. Only one job is active at a time, but a single job may 
contain thousands of tiles.

### Persistent workers to avoid startup latency

The Server starts worker processes once during service startup and keeps them alive for the life of the service. This avoids
per-job startup overhead and allows the Server to respond quickly to new render requests, especially small preview renders.

### Shared-memory caching

GIS inputs such as DEM and lithology datasets are large and expensive to load. A persistent **Shared Memory (SHM) Registry** 
allows 
the Server to retain loaded raster blocks across render jobs up to the configured size. When a user changes styling for the same 
files, the Server can 
reuse raster data already in memory instead of rereading it from disk. On launch, the Orchestrator synchronizes the runtime 
with `manifest.region_id`.   
A static cache retains input blocks across compatible jobs, avoiding the cache thrashing that LRU can produce during repeated
sequential scans. Separate transit buffers reserve reusable capacity so retained cache entries cannot consume all buffers needed 
to advance the pipeline.

### Message control

All messages have a message type. 

## Process Topology

- 1 Orchestrator
- N Reader processes
- N Renderer processes (`worker_q`)
- 1 Writer process

## Core Model

Rendering is tile-based and highly parallel. Each tile may depend on multiple input source blocks, and a tile cannot be rendered 
until all required inputs have been loaded. Once a tile’s inputs are ready, the tiles can be rendered and written in any order.

Only one job is active at a time, but a job may contain thousands of tiles.

`JobManifest` holds configuration, required resources, output paths/profile, region ID, optional preview envelope, write offset, 
render parameters, and source dimensions. `JobControl` holds the active manifest, total/written tile counts, and elapsed time. 
Its `busy` property means a manifest is present; clearing it returns the local job ID to `"-1"`.

The Orchestrator receives job IDs through resolved manifests.  `JobContextStore` publishes the ID with three pickled context payloads;
context getters reject an 
expected-ID mismatch. 

For `BLOCK_LOADED` and `TILE_WRITTEN`, the Orchestrator accepts only the local active job ID and rejects all completions during 
cancellation. `TILES_FINALIZED` uses a separate strict check: an unexpected ID or no active job raises an exception. 

---

## Execution Flow: Happy Path

The implementation uses `reader_q`, `worker_q`, and `writer_q` for stage work, `status_q` for incoming Orchestrator events, 
and `response_q` for client responses.

1. `JOB_REQUEST` appends a request to a FIFO list. If another job is active, the client receives a Warning saying the request is queued .
2. `JobResolver.create_job_manifest()` resolves the request. The Orchestrator verifies that required sources have allocated pools. 
3. Recognized preparation failures reject the request with Cancel severity and continue to the next request. If `reuse_output` is true, the existing final path is reported complete without launching workers or publishing new contexts.
4. For a render job, initialize render engines, synchronize geography, remove any existing temporary output, and create the physical temporary raster through `IOSystem`.
5. Reset registry session telemetry, prepare the three contexts, and generate output windows. Windows are at most 256 × 256 pixels, starting at the preview envelope origin or covering the full anchor raster; edge windows are clipped.
6. Install `JobControl`, publish contexts through the runtime, initialize the Dispatcher, and prime up to 10 tiles. Dispatcher initialization best-effort drains Reader and Renderer queues.
7. Cache misses produce `LOAD_BLOCK` packets in `reader_q`; fully cached tiles go directly to `worker_q` as `RENDER_TILE`.
8. Accepted `BLOCK_LOADED` events decrement per-tile dependencies. At zero, send `RENDER_TILE` to `worker_q`.
9. The stage protocol expects Renderer output to reach the Writer and a `TILE_WRITTEN` event to reach `status_q`. 
10. Each accepted, tracked `TILE_WRITTEN` releases source references and increments progress. Dispatch one replacement tile unless the total has been reached; duplicate completions for removed tiles do not increment the count.
11. Once written count reaches the total, send `JOB_DONE` to `writer_q` and wait for `TILES_FINALIZED`, whose payload is the job ID. This acknowledgement is treated as confirmation that output is closed.
12. Promote temporary output using `Path.replace(final_path)`, send client completion, print cache statistics, clear local `JobControl`,
and examine the next queued request. 

Progress heartbeats run at most once every 0.3 seconds while a job is active and not cancelling. They report written-tile percentage
clamped to 0.01–99.99; completion is a separate message. 


```mermaid
flowchart TD
    A[Prepare request] --> B{Reuse output?}
    B -->|Yes| C[Report existing output]
    B -->|No| D[Create output and publish contexts]
    D --> E{Inputs cached?}
    E -->|No| F[Load missing blocks]
    E -->|Yes| G[Render and write tile]
    F --> G
    G --> H{All tiles written?}
    H -->|No| E
    H -->|Yes| I[Request Writer finalization]
    I --> J[Promote output and clear local job]
```

## Error Handling and Lifecycle

The Orchestrator forwards worker `ERROR` packets to the client before acting on severity:

* **Warning:** Continue processing.
* **Cancel:** Begin cancellation only if the supplied job ID matches the active job.
* **Fatal:** Stop the event loop and delegate teardown to `runtime.stop()`.

During manifest preparation, `ValueError`, `OSError`, XML parse errors, and `ConfigValidationError` reject only that request. Structured configuration diagnostics may be included in the client report. Engine initialization and launch occur outside this catch; exceptions there reach the main loop's fatal-shutdown handler.

Cancellation calls `runtime.cancel_active_job()`, immediately releases tracked source references through `dispatcher.abort_job()`, and sends `JOB_CANCEL` to the Writer. Local job state remains busy until `WR_ABORT_COMPLETE`; then the Orchestrator clears it and starts the next request. The acknowledgement handler ignores its payload and does not validate its job ID. Writer deletion/closure and runtime invalidation are delegated; the supplied code does not establish that all Readers and Renderers have stopped before released memory is reused, nor does abort clear static cache entries.

The client initiated cancel is not currently supported. 
Error-driven cancellation is registered through `ERROR`.

Output-publication failure is an exception to the normal Fatal behavior: it best-effort deletes the temporary file, reports Fatal to the client, clears local job state, and starts the next queued request without invoking shutdown.

Shutdown sets `running=False` and calls `runtime.stop()`.  The idle timer 
measures time without a new `status_q` message.

See [Error Handling and Lifecycle Management](error_handling.md) for the broader policy.

---

## Pipeline Responsibilities

The Pipeline owns execution infrastructure, lifecycle, and dispatch. Its responsibilities include:

* allocate and manage shared-memory blocks and output buffers
* delegate stage queue creation to the runtime; the input pool free-slot queue uses `multiprocessing.Queue`
* create global source resources in shared memory at startup
* start and supervise Reader, Renderer, and Writer processes through the runtime
* manage queue topology, scheduling, and job lifecycle
* maintain cache state and request geography synchronization using `manifest.region_id`
* dispatch work and track tile dependencies, progress, completion, and errors
* provide Pipeline-managed buffers and blocks to render stages
* publish worker context payloads into shared memory
* manage client messaging, including progress, success, failure, and error messages
* dispatch messages based on a fixed dispatch table
* promote the temporary output file to the final output file
* manage startup, shutdown, and fatal-error lifecycle behavior
* manage free-queue or slot-return behavior for reusable resources

## RenderSystem Responsibilities

The `RenderSystem` owns rendering semantics and stage behavior. Its responsibilities include:

* define the global source universe and the job-specific required source subset
* validate render requests and render configuration
* resolve a request into a render-ready job artifact
* implement Reader logic that fills Pipeline-managed input blocks
* implement Renderer logic that renders into Pipeline-managed output buffers
* implement Writer logic that consumes Pipeline-managed rendered output
* create render-specific per-job and per-worker context
