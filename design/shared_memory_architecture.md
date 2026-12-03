# Shared Memory  Architecture

## Purpose and Scope

LandWeaverServer uses shared-memory raster pools to make tile data available to multiple processes without passing raster arrays 
through work queues and to allow data caching. The Pipeline manages allocation, cache state, tile dependencies, and resource release. Rendering stages 
access the assigned slots through NumPy views.

## Core Model

A **tile** is an output window to render. A **source block** contains the input data and validity mask required from one source 
for that tile, including its halo. A **slot** is a fixed-capacity position in a source's memory pool.

Each active tile holds a mapping from `SourceKey` to `SourceBlockRef`. The reference identifies a slot and its valid geometry; 
it does not contain the raster array. A slot ID is only meaningful within its source pool, not globally.

| Component          | Responsibility                                                                                              |
|--------------------|-------------------------------------------------------------------------------------------------------------|
| `PoolSpec`         | Defines data and mask shapes and dtypes.                                                                    |
| `SharedMemoryPool` | Allocates named memory segments, exposes array views, and maintains a queue of available slot IDs.          |
| `SlotRegistry`     | Partitions source pools into static and transit slots, maps cached windows to slots, and tracks references. |
| `SourceBlockRef`   | Carries a slot ID, valid height and width, and optional inner slices.                                       |
| `SourceBlockView`  | Provides process-local NumPy views over the referenced data and mask.                                       |
| `TileDispatcher`   | Resolves tile inputs, tracks outstanding reads, creates render packets, and releases source references.     |
| `BlockPool`        | Provides similar slot storage using ordinary process-local NumPy arrays rather than shared memory.          |

The registry's dictionaries and dispatcher state are ordinary Python objects owned by the coordinating process. The raster bytes 
reside in shared memory. The available-slot queue is a `multiprocessing.Queue` carrying integer slot IDs.

## Memory Layout and Access

Each `SharedMemoryPool` creates three named segments:

| Segment         | Contents                                                                  |
|-----------------|---------------------------------------------------------------------------|
| `<prefix>_data` | Raster values for all slots.                                              |
| `<prefix>_mask` | Validity masks for all slots.                                             |
| `<prefix>_sig`  | A session signature used by `verify_connection()` to check pool identity. |

Data and mask arrays use the layout `(slots, bands, height, width)`. Their shapes and dtypes are configured independently. 
Two-dimensional shapes are normalized to a single band; the current shape helper also recognizes channel-last shapes using a 
small final-dimension heuristic. Pool specifications therefore need unambiguous dimensions.

Each process lazily constructs and caches its own NumPy array wrappers over the shared segments. `view(ref)` selects a slot and 
crops it to `ref.data_h_w`. These slices reference the existing shared bytes.

**In-place shared-memory processing** means stages can access the same allocated storage and update assigned buffers without 
transferring raster payloads between processes. The pool also provides `write()` and `write_at_slot()` methods that copy supplied 
arrays into that storage.

Input blocks and masks are not modified by downstream stages by policy. Render operations that change data use working or output 
storage so cached inputs remain reusable. Readers load source bytes; the Orchestrator coordinates allocation. The supplied pool 
views remain writable.

## Static Cache and Transit Buffers

The registry divides each source pool into two groups:

| Slot group      | Allocation policy                                                          | After the last reference is released                    |
|-----------------|----------------------------------------------------------------------------|---------------------------------------------------------|
| Static cache    | Retains the first distinct windows admitted while capacity remains.        | Keeps the window mapping and raster contents for reuse. |
| Transit buffers | Provides reusable slots for uncached blocks when the static cache is full. | Returns the slot to the available queue.                |

**A static cache provides predictable reuse across repeated sequential raster scans.** With LRU, a scan of 1,000 blocks through a 100-block cache leaves blocks 901–1,000 cached. The next scan begins at block 1 and evicts those blocks before reaching them, potentially producing no cache hits. The static cache instead preserves the first admitted blocks across compatible jobs, without eviction or replacement until the cache context is reset.

**Transit buffers prevent retained cache entries from consuming all capacity needed to advance the pipeline.** Static slots remain reserved even when no tile references them. A separate transit allocation ensures that additional blocks can still be loaded and processed after the cache fills. Transit capacity must accommodate the tiles in flight; if it is exhausted, the current implementation raises an error rather than waiting indefinitely.

The registry calculates:

```python
static_max = min(static_count, first_pool.slots - 1)
transit_max = first_pool.slots - static_max
```

With valid nonnegative configuration, this reserves at least one transit slot in the first pool. The partition calculation assumes compatible slot counts across source pools.

For each source, cache entries are keyed by the requested tile window:

```text
(col_off, row_off, width, height)
```

`get_or_allocate()` follows three paths:

1. **Static hit:** Return the cached slot and increment its reference count. No read is requested.
2. **Static space available:** Reserve a static slot and record its mapping. Return a cache miss so the Reader loads the block.
3. **Static cache full:** Acquire a transit slot and return a cache miss. Transit blocks are not added to the static cache.

Transit allocation is nonblocking: if no slot is immediately available, it raises an error without waiting for another tile or evicting a static entry.

## Tile Geometry and Halos

For every required source, the Dispatcher obtains the configured `halo_px` and calls `get_read_geometry()` with the tile window and source dimensions. When no source specification is available, the current fallback halo is 64 pixels.

The resulting reference carries:

* `slot_id`: the assigned position in the source pool;
* `data_h_w`: the valid block extent, including the halo as calculated by the geometry helper;
* `inner_slices`: the tile interior within that block.

Pool capacity is fixed, but valid extents may be smaller for edge tiles. Consumers must use the reference geometry rather than assume the entire slot contains valid data. The write helpers fill the supplied extent; they do not clear unused portions of the slot.

## Dispatch and Completion

The Dispatcher prepares packets and returns them to the Orchestrator, which routes the work to the appropriate queues.

```mermaid
flowchart TD
    A[Allocate tile source references] --> B{All sources cached?}
    B -->|Yes| E[Render tile]
    B -->|No| C[Load missing source blocks]
    C --> D[Track block completions]
    D -->|All required reads complete| E
    E --> F[Write output tile]
    F --> G[Release source references]
    G --> H[Retain static slots]
    G --> I[Return unused transit slots]
```

1. `initialize_job()` installs the manifest and window iterator, clears tile bookkeeping, and performs a best-effort drain of the Reader and Worker input queues.
2. `get_priming_list()` prepares up to `max_tiles_in_flight` tiles, set to 10 by the Orchestrator. Each accepted tile-write completion dispatches at most one replacement. The Dispatcher does not independently enforce a steady-state concurrency limit. The Orchestrator generates windows of at most 256 × 256 pixels, clipped to the preview envelope or full anchor extent.
3. `dispatch_next_tile()` allocates references for the manifest's required sources and records a per-tile `pending_blocks` count.
4. Cache misses produce `LOAD_BLOCK` envelopes with the source, tile, target slot, window, halo, and job ID. An entirely cached tile returns a `RenderPacket` immediately.
5. Each accepted block completion decrements the pending count. At zero, the Dispatcher returns a render packet containing the source-reference map.
6. After the output tile is written, `on_tile_written()` removes its tracking entry and releases every source reference.

Source references are held until output write completion, even though source reading by the Renderer may finish earlier. Static slots remain cached; transit slots become reusable when their reference count reaches zero.


## Shared Job-Context Segment

`JobContextStore` uses a dedicated segment, separate from raster pools. The creator allocates 4 MiB by default and records ownership; other processes attach by name. Its header uses `struct` format `"64s III"`, with size computed by `struct.calcsize()`.

| Field                  | Content                                                  |
|------------------------|----------------------------------------------------------|
| Job ID                 | UTF-8 bytes truncated to 64 bytes and padded by `struct` |
| Three unsigned lengths | Reader, Renderer, and Writer pickle sizes                |
| Payloads               | Reader pickle, then Renderer pickle, then Writer pickle  |

`write_contexts()` pickles all three contexts, checks the combined size against configured capacity, writes payloads first, and writes the header last. Excess size raises `MemoryError`. The header-last assignment is a publication convention; the implementation contains no lock, version/retry protocol, or reader acknowledgement establishing atomic publication. Existing payload bytes are overwritten before the new header, so this is not double buffering.

Each context getter checks the expected job ID once, then unpickles its payload into a process-local object. `get_job_id()` simply reads the ID. There is no post-read revalidation. `set_job_cancel()` and `set_shutdown()` replace the header ID with their imported sentinels while preserving stored lengths; they do not erase payloads or stop a process. `cleanup()` closes the attachment and unlinks only for the owner.

This control path serializes and copies metadata; it does not provide shared live Python objects. The attached dataclasses are mutable. Safe publication still depends on coordination outside `JobContextStore`.

## Process-Local Context Resources

| Context | Job data and local behavior |
| --- | --- |
| `ReaderContext` | Configuration, anchor key, and source paths. Lazily creates an `IOManager` and enters it to open local file handles. Reopening first closes existing resources. |
| `WorkerContext` | Configuration, themes, compositor, pipeline, anchor, surface inputs, resources, and noise registry. `open_local_resources()` attaches noise providers to shared memory; `close_local_resources()` is a no-op. |
| `WriterContext` | Output path/profile and row/column offsets. Lazily opens the already-created temporary raster with Rasterio `r+`; missing output raises `FileNotFoundError`. It does not create or delete the file. |

Reader and Writer cleanup suppress close errors and clear their local handle fields.

`JobManifest` carries the job's paths, resource requirements, geometry, configuration, and `reuse_output` decision.
`JobControl` holds local progress and ownership of the active manifest; clearing it does not modify shared memory. 
Reusing an existing final output skips context publication and tile dispatch entirely.

## Context Changes, Cancellation, and Cleanup

`start_session()` resets hit/miss and peak-usage telemetry without clearing the cache. This allows compatible jobs to reuse retained 
source blocks.

`reset_context(new_context_id)` clears static mappings and reference counts and restores mapped static slot IDs to the static available
list. It retains the allocated shared-memory segments and does not erase their bytes. It does not reclaim outstanding transit 
allocations; callers must complete resource release before resetting the context.

Before launching tiles, the Orchestrator calls `runtime.sync_to_geography(manifest.region_id)`, then later resets telemetry with 
`start_session()`. The runtime synchronization implementation and derivation of the region ID are not supplied. The registry 
does not calculate file hashes or detect source changes. The caller must reset it whenever cached contents or geometry are no longer valid. The cache key itself excludes filenames, timestamps, halo size, and transformation settings.

`abort_job()` releases references for all tracked tiles and clears the active manifest and iterator. It does not stop an executing 
Reader or Renderer, remove static cache mappings, or clean up rendered-output slots. Those actions belong to the surrounding 
lifecycle implementation.

The  cancellation sequence is: call `runtime.cancel_active_job()`, call `dispatcher.abort_job()`, send `JOB_CANCEL` to the 
Writer, and wait for `WR_ABORT_COMPLETE` before clearing `JobControl` and starting another job.  Client `JOB_CANCEL` is not 
registered, although error-driven cancellation uses this sequence.

On normal completion, the Orchestrator requests `JOB_DONE`, waits for the matching `TILES_FINALIZED` ID, promotes the temporary 
raster with `Path.replace()`, notifies the client, and clears local job state.  
Publication failure reports Fatal but clears the job and continues the queue. Shutdown delegates to `runtime.stop()`; 

`SharedMemoryPool.cleanup()` closes and unlinks its data, mask, and signature segments. The owner must coordinate cleanup with 
worker termination and outstanding views. Pool prefixes must also be controlled: pool creation replaces an existing segment with 
the same name.

## Coordination Requirements

The following requirements define how the surrounding Pipeline must use these components safely:

* **Validate job IDs before dispatching completion events.** The Orchestrator enforces this for `BLOCK_LOADED` and `TILE_WRITTEN`, comparing against local `JobControl` and rejecting events during cancellation. Dispatcher methods do not independently validate the job; tile IDs restart for each job. Writer abort acknowledgements are not ID-checked.
* **Do not treat a reservation as a completed read.** A static mapping is installed before its Reader finishes. The registry has no separate loading/ready state; overlapping requests for the same key require external coordination or a dispatch guarantee that prevents premature reuse.
* **Protect memory still used by executing processes.** Queue draining and reference release do not establish that earlier work has stopped accessing a slot. Cancellation must coordinate that boundary before reuse or context changes.
* **Invalidate incomplete cached blocks after failed reads or cancellation.** Releasing their references alone leaves static mappings intact.
* **Deliver one completion per outstanding source read.** Dependency tracking is a count, not a set of completed source IDs. Duplicate completions can produce premature readiness; a negative count raises an error.
* **Handle partial allocation failures.** A tile enters `active_tiles` only after all source allocations succeed. If allocation fails midway, previously acquired references need cleanup outside the normal tracked-tile release path.

The Orchestrator supplies completion-ID checks, but the  modules do not  enforce   
memory-safety boundaries. Cancellation releases references before Writer acknowledgement, and there is no Reader/Renderer stop 
acknowledgement.

## Capacity and Diagnostics

Raster memory is allocated up front. For each pool, its data and mask storage is:

```text
slots × (data elements per slot × data item size
       + mask elements per slot × mask item size)
```

Each pool also has a 64-byte signature segment, plus queue and process-local bookkeeping overhead. Transit capacity must cover 
concurrently held uncached blocks; source slots remain held through tile write completion. The allocation error suggests
increasing `transit_buffer_factor` or reducing concurrent render processes.

The registry records cache hits and misses and per-source transit usage and high-water marks. `get_telemetry()` reports 
aggregate data/mask memory, but its static-use and transit high-water fields describe the first source pool. Its reported 
cold/warm status indicates whether a cache hit occurred during the session. 

