# Error Handling and Lifecycle Management

## 1. Strategy Overview and Purpose

The Rendering system has a Daemon for producing renders and a client for editing settings and displaying results.
The Daemon may encounter deadlocks, errors, and warnings during processing. This document provides the design for
handling errors in a multiprocess Daemon with a separate client. Errors range from fatal system errors to incorrect parameter settings.
These can result in a warning being sent, a job being cancelled, or the Daemon shutting down.
The primary purpose of this error-handling architecture is to ensure system stability, prevent resource leaks,
and provide fast and clear feedback to the client, including notifying the client of incorrect parameter settings
or missing files.

The Daemon has multiple read and render processes and one write process.  This means the Orchestrator needs to handle
asyncronous responses from all the processes.

At a high level the Server is split into pipeline functions and render functions.  Ideally the pipeline handles orchestration
and shared resources and knows nothing about rendering.  Conversely the rendering functions only know render operations and no
nothing about shared resource management.

### 1.1 Job ID

The Daemon runs one job (render) at a time. It stores the current job_id in
Shared Memory `job_id` as the single point of truth to coordinate all processes. This allows the system to synchronize state across
multiple processes without the need for complex broadcast signals. Each reader/render/writer task sits waiting on its queue.
Every time a task removes a queue item,
it checks the Shared Memory `job_id` and uses the job_id to handle each message appropriately. If the job ID for the task does
not match the shmem job_id and is positive that message is ignored.  The task only does work when its job ID matches the message
job_id.  Negative job_ids indicate key system status that the task will also act on.

The orchestrator
also validates the job_id in received messages.

| Job Id | Usage         |
|--------|---------------|
| -3     | SHUTTING_DOWN |
| -2     | JOB_CANCELLED |
| -1     | IDLE          |
| >=0    | Valid Job     |

### 1.2 Shutdown and Cancellation Strategies

Because the Daemon uses multiple processes, there are challenges in synchronizing all the processes.  
Two different strategies are used for shutdown versus job
cancellation to minimize the complexities of synchronization.
The **Daemon** employs a "Passive Invalidation" strategy for job cancellation and
an "Active Poisoning" strategy for system shutdown.

### 1.3 Severity and Exception Classification

All errors are propagated from worker processes to the Orchestrator through an `ErrorPacket`. The Orchestrator acts
on the assigned severity:

* **Warning:** Logged and sent to the client; the current job continues.
* **Cancel:** The current job cannot produce a correct raster, but the Daemon and worker processes remain healthy.
  The Orchestrator cancels only the current job and reports the error to the client
* **Fatal:** The failure indicates an unexpected programming, process, shared-memory, or infrastructure error.
  The Daemon shuts down because continued execution cannot be assumed safe.

The key design rule is that **error classification is explicit**. The system does not infer user/configuration errors
from broad Python exception types such as `ValueError`, `KeyError`, or `RuntimeError`.

Expected job-scoped failures raise a dedicated job-cancel exception (for example, `JobCancelError`) or a more specific
exception derived from it. Typical examples include:

* missing required render or factor parameters;
* invalid configured ranges or incompatible parameter combinations;
* references to unknown configured factors, surfaces, buffers, noise IDs, or sources;
* missing or unusable input resources;
* invalid user expressions or other configuration that prevents a correct render.

These failures mean that the **job is invalid, not the Daemon**. They propagate to the worker loop and are reported
as **Cancel** errors. The worker remains alive and available for subsequent jobs.

Unexpected exceptions are treated as **Fatal**. Examples include violated internal invariants, unexpected attribute or
index errors, corrupt IPC/shared-memory state, and other failures that were not deliberately classified as job errors.
These indicate a probable programming or infrastructure defect.

Warnings are handled directly by the component that detects the condition when the raster can still be produced
correctly. Warnings do not use exception propagation for normal control flow.

#### Exception Ownership

The component that understands the meaning of a failure is responsible for classifying it.

For example, a factor operation that requires `zero_at` knows that a missing `zero_at` is invalid user configuration.
It should therefore raise a job-cancel exception with a clear message rather than allowing a raw `KeyError` or a
guessed default value to escape.

Intermediate render layers such as `FactorEngine`, `SurfaceEngine`, `CompositingEngine`, and `render_task` may add
diagnostic context, but they must **preserve the original exception classification**. In particular, they must not
convert every exception into a generic `RuntimeError`, because doing so destroys the distinction between a bad job
and a programming failure.

The Reader, Worker, and Writer loops are the **policy boundary**:

* a job-cancel exception is converted into a Cancel `ErrorPacket`, and the process remains alive;
* any unexpected exception is converted into a Fatal `ErrorPacket`, and the affected process terminates;
* local cleanup that must occur before propagation remains the responsibility of the component that owns the
  resource.

Where a configuration error can be detected without tile data, validation should preferably occur during job
preparation so the job fails before tile dispatch begins. Runtime validation remains a defensive backstop.

### 1.4 Orchestrator State Machine

| State                         | Event                              | New State         |
|-------------------------------|------------------------------------|-------------------|
| Initial                       |                                    | **IDLE**          |
| **IDLE**                      | `Op.JOB_REQUEST`                   | **RUNNING**       |
| **RUNNING**                   | `Op.JOB_CANCEL` (User)             | **CANCELLING**    |
| **RUNNING**                   | `Op.ERROR (Sev 1)` (Job Error)     | **CANCELLING**    |
| **RUNNING**                   | `Op.TILES_FINALIZED` (Success)     | **IDLE**          |
| **CANCELLING**                | `Op.WRITER_ABORTED` (Cleanup Done) | **IDLE**          |
| **ANY**                       | `Op.SHUTDOWN`                      | **SHUTTING_DOWN** |
| **ANY**                       | `Op.ERROR (Sev 0)` (Fatal)         | **SHUTTING_DOWN** |
| **RUNNING** or **CANCELLING** | `Watchdog Timeout`                 | **SHUTTING_DOWN** |
| **SHUTTING_DOWN**             | `Process Join`                     | **EXIT**          |
| **SHUTTING_DOWN**             | `Join Timeout`                     | **EXIT**          |

---

## 2. Pipeline Orchestrator (The Authority)

The Orchestrator manages the global state and coordinates the cleanup of the pipeline.

**2.1 Shutdown (Severity 0 / System Command)**

1. **Transition:** Move to **SHUTTING_DOWN** state.
2. **State Update:** Sets Shared Memory `job_id` to `"SHUTTING_DOWN"`.
3. **Poison Pill Distribution:** Queues `Op.SHUTDOWN` to Readers, then Workers, then Writer.
4. **Wait:** Orchestrator waits for worker processes to `join()` with a 5-second timeout.
5. **Final Cleanup:** Unlinks all system-level SHM segments (Registry and Noise).
6. **Client Notification:** Sends `system_offline`.

**2.2 Job Cancel (Severity 1 / User Command)**

1. **Transition:** Move to **CANCELLING** state.
2. **State Update:** Sets Shared Memory `job_id` to `"JOB_CANCELLED"`.
3. **Writer Notification:** Queues `Op.JOB_CANCEL` to `writer_q`.
4. **Resource Reclamation:** Calls `dispatcher.abort_job()` immediately to release Registry slots in the Orchestrator's
   memory.
5. **The Wait (Handshake):** The Orchestrator continues its `run_loop` but **blocks** `_start_next_job` while in the *
   *CANCELLING** state.
6. **Resolution:** Upon receiving `Op.WRITER_ABORTED`, transition back to **IDLE** and trigger `_start_next_job` if
   there are pending jobs in the queue.

**2.3 Heartbeat Monitor**
> NOT IMPLEMENTED
Since the pipeline is designed for high throughput (tiles every ~60ms), a total lack of messages while a job is
active is a definitive sign of failure.

* **Last Activity Timer:** The Orchestrator resets a `last_message_ts` every time it receives *any* valid message
  from the `status_q` .
* **The Threshold:** If the state is `RUNNING` or `CANCELLING` and the timer exceeds a threshold,
  a deadlock is declared.
* **The Reaction:** A deadlock is always **Severity 0 (Fatal)**. If the pipeline has stopped moving, the internal
  state of the Processes, Queues or SHM is likely compromised, and a full system restart is the only safe recovery.

**2.4 Client Messages**
---

## 3. Reader Process (Passive Input)

Readers are responsible for stopping the flow of raw data into the system.

### 3.1 Shutdown

1. **Detection:** Receives `Op.SHUTDOWN` from `reader_q`.
2. **Action:** Closes all process-local Rasterio dataset handles.
3. **Exit:** Terminates the process immediately.
   Note: because it stops reading the queue upon Op.SHUTDOWN message, other queued shutdown messages will go to
   the remaining readers.

### 3.2 Job Cancel

1. **Detection:** On every `read_q.get()`, the Reader compares the packet `job_id` against the Shared Memory `job_id`.
2. **Action:** If the packet Job ID doesn't match the current SHM ID, the Reader discards the packet.
3. **Recovery:** The process remains alive and returns to the queue to wait for a valid `job_id`.
   Note: when the Reader receives the next LOAD_BLOCK, it will use the context to reinitialize all IO.

---

## 4. Render Process (Passive Compute)

Renderers are responsible for stopping heavy CPU tasks for invalid jobs.

### 4.1 Shutdown

1. **Detection:** Receives `Op.SHUTDOWN` from `work_q`.
2. **Action:** Discards transient NumPy arrays and local Workspace engines.
3. **Exit:** Terminates the process immediately.
   Note: because it stops reading the queue upon Op.SHUTDOWN message, other queued shutdown messages will go to
   the remaining renderers.

### 4.2 Job Cancel

1. **Detection:** On every `work_q.get()`, the Renderer compares the packet `job_id` against the Shared Memory `job_id`.
2. **Action:** If the `job_id` doesn't match the current SHM ID, the Renderer discards the packet.
3. **Recovery:** The process remains alive and returns to the queue to wait for a valid `job_id`.

> Note: the task may already be processing a tile when the server sets that job_id to cancel.

### 4.3 Render Exception Routing

Render-stage functions do not make global lifecycle decisions. They perform their work, clean up resources they
directly own when necessary, and allow exceptions to propagate to the Worker loop.

The Worker loop classifies the propagated exception:

* **Job-cancel exception:** Send a Cancel error for the current job and continue servicing future jobs.
* **Unexpected exception:** Send a Fatal error and terminate the worker so the Orchestrator can shut down the Daemon.

This keeps lifecycle policy out of factor, surface, compositing, and tile-render functions while allowing those
components to provide precise diagnostic messages.

Library and engine layers should preserve exception identity while adding context. For example, if a factor operation
raises a job-cancel exception because a required parameter is missing, `FactorEngine` may report which factor failed
but must re-raise the same job-cancel classification rather than wrapping it in a generic `RuntimeError`.

`render_task` similarly remains policy-free. Its only exception handling is narrow resource-ownership cleanup,
such as releasing an output-pool slot acquired by the task before re-raising the original exception.

---

## 5. Writer Process (Active Cleanup)

The Writer is the sole process responsible for managing the integrity of the output file.

### 5.1 Shutdown

1. **Detection:** Receives `Op.SHUTDOWN` from `writer_q`.
2. **Action:**
    * Flushes any pending buffers to disk.
    * Closes the Rasterio destination handle.
    * Unlinks (deletes) the current `.tmp` file to prevent stale artifacts.
3. **Exit:** Terminates the process.

**5.2 Job Cancel**

1. **Detection:** Receives `Op.JOB_CANCEL`.
2. **Action:**
    * Immediately closes the Rasterio dataset handle.
    * Unlinks (deletes) the `.tmp` file.
    * **Crucial:** Does not flush buffers; it prioritizes immediate deletion of the invalid file.
3. **Handshake:** Sends `Op.WRITER_ABORTED` back to the Orchestrator.
4. **Recovery:** Returns to the queue.

---

## 6. Client Communication (Outgoing JSON)

The following messages are dispatched to the client proxy during error/lifecycle events:

* **Job Completion:**
  `{"msg": "complete", "job_id": "...", "path": "...", "duration": 1.23}`
* **Job Progress (Heartbeat):**
  `{"msg": "progress", "request_id": "...", "progress": 85, "message": ""}`
* **Job Error/Cancellation:**
  `{"msg": "error", "job_id": "...", "message": "Stage failure: [Reason]"}`
* **System Failure:**
  `{"msg": "error", "job_id": "system", "message": "Fatal system error: [Traceback Summary]"}`
* **System Shutdown:**
  `{"msg": "system_offline", "message": "Daemon shutting down."}`


### The Foundation (States & IDs)

1. **`JobContextStore`:**  the logic to store and retrieve the integer Job IDs (-3 to N) in Shared
   Memory.
2. **Formalize Orchestrator States:** Has `self.state` variable to `PipelineOrchestrator` using an `Enum` (IDLE,
   RUNNING, CANCELLING, SHUTTING_DOWN).
3. **Passive Invalidation:** Has `sync_ctx_for_packet` utility (used by all workers) to strictly compare packet
   IDs against the current SHM ID.

### The Active Handshake (Job Cancellation)

**Goal:** Prevent file locks and Shared Memory slot leaks during a "Cancel" event.

1. **Orchestrator `abort_job`:**  `dispatcher.abort_job()` iterates through `active_tiles` and calls
   `registry.release()` for every slot. This ensures RAM is freed even if the worker never finishes the tile.
2. **Writer Cleanup:**  Writer handles `Op.JOB_CANCEL`. It must close the file handle, delete the `.tmp`
   file, and send `Op.WRITER_ABORTED`.
3. **Orchestrator CANCELLING State:** `_start_next_job` blocks if `state == CANCELLING`. Updates the loop to
   transition to `IDLE` only when `WRITER_ABORTED` is received.

### Active Poisoning (System Shutdown)

**Goal:** Clean exit and OS resource reclamation.

1. **Poison Pill Distribution:** the `_handle_shutdown` method  sets SHM to -3 and distributes the
   `Op.SHUTDOWN` envelopes in the correct order (Readers $\rightarrow$ Workers $\rightarrow$ Writer).
2. **Process Join:** the `join()` logic has timeouts to the Orchestrator to ensure child processes are reaped.
3. **SHM Unlink:** the final step of the Orchestrator's life is unlinking the `SlotRegistry` and `NoiseLibrary`
   segments so the OS stays clean.

### Error Handling Details

#### Parameter error handling
     Safe optional parameter missing
        → use documented neutral/default value

    Required parameter missing or invalid job configuration
        → raise JobError(...)

render/factor_library.py
render/surface_library.py
render/compositing_library.py

#### Exception processing
render/factor_engine.py
render/surface_engine.py
render/compositing_engine.py
    Add context if useful
    Preserve JobError classification

render/render_task.py
    Perform local resource cleanup only
    Preserve JobError classification


#### Noise Handling

Noise is handled a little differently because it is creates in shmem at startup

render/noise_library.py
render/noise_engine.py
    Noise is prepared before tile rendering because generation is expensive
    and the resulting noise resources are stored in shared memory.

    Invalid noise configuration or other expected job-scoped failure
        → raise JobError(...)
        → fail during job preparation
        → do not begin tile rendering

    Unexpected failure while generating or publishing shared noise state
        → preserve as unexpected exception
        → fatal path


pipeline/job_loops.py
    JobError
        → Severity.CANCEL
        → cancel current job
        → worker/process remains alive

    Any unexpected exception
        → Severity.FATAL
        → daemon shutdown path