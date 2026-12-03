# Client RequestID

## 1. Purpose

The client assigns a **RequestID** that uniquely identifies each render request. The server returns the same RequestID in every 
response associated with that request so the client can correlate progress, queued notifications, completion, warnings, and errors.

RequestID is a client-facing correlation identifier. The server retains a separate, internal **JobID** for execution and worker 
coordination. JobID is not returned to the client.

## 2. Design Principles

- **Client ownership:** The client assigns a new RequestID for every submitted render request, including repeated renders of the 
same configuration.
- **End-to-end identity:** The server preserves RequestID unchanged; it never substitutes its internal JobID.
- **Identity propagation:** Before dequeue, RequestID stays in the existing queued request dictionary. After dequeue, `JobManifest` 
carries RequestID for job preparation and execution responses.
- **Manifest ownership:** Only `JobResolver` creates or modifies `JobManifest`. The orchestrator and other components treat its 
fields as read-only.
- **Separate responsibilities:** Manifest status describes successful **manifest resolution**, not pipeline execution or runtime 
capability.
- **No filename impact:** RequestID does not participate in output filenames, temporary filenames, or cache keys.
- **Preserve behavior:** Existing error formatting, queueing, worker coordination, socket handling, render locking, and 
deterministic output filenames remain unchanged. Warning lifecycle behavior is **unverified** and not part of this change.

## 3. Protocol Changes

### 3.1 Render Request

Add a required `request_id` field to the render-request envelope. Define and validate its format consistently in shared `protocol.py`, 
alongside existing request validation. RequestID must be suitable for distinguishing requests across client restarts.

The existing internal server JobID remains independent of RequestID. A request is **accepted** only after the protocol envelope and 
RequestID pass validation.

### 3.2 Server Responses

Define the existing server-to-client response payloads in shared `protocol.py` rather than constructing their wire-format 
dictionaries in `PipelineOrchestrator`. Use small, explicit response definitions (`ProgressResponse`, `CompleteResponse`, 
and `ErrorResponse`) with JSON-compatible serialization; retain the existing message types and fields except for RequestID 
replacing client-facing JobID. Do not add a generic messaging framework, alter transport, or change when responses are sent.

Add `request_id` to every response associated with an accepted request:

| Message | Requirement |
|---|---|
| `progress` | Include originating RequestID |
| `complete` | Include originating RequestID |
| `error` | Include originating RequestID for both warnings and terminal errors |
| Queued notification | Include originating RequestID |

The returned value must exactly match the submitted RequestID. Keep existing response content—severity, message, report, and 
output path—unchanged. **Do not return JobID** to the client. A progress message must use the same `request_id` key as other responses.

System-level messages unrelated to any render request may omit RequestID. Protocol-rejection messages for malformed input that 
lacks a valid RequestID are also outside the accepted-request guarantee. The existing `ClientProxy` protocol-rejection response must also use the shared `ErrorResponse` definition when it can supply a valid RequestID; continue to support errors without an identifiable request.

### 3.3 Warning Processing — Unverified / Deferred

`Severity.WARNING` is defined as nonterminal, but the current `RenderClient` response handler disconnects its socket after 
receiving an `error` message regardless of severity. End-to-end warning processing has **not been verified**. This possible 
mismatch is a **deferred issue**, not a justification for altering socket, connection, or warning lifecycle behavior in the 
RequestID implementation. For this change, verify only that warning responses carry the correct RequestID; do not claim that 
warnings operate correctly end-to-end.

## 4. JobManifest

Preserve the existing rendering fields and internal `job_id`. Add only:

- `request_id`: The client's original identifier.
- `manifest_status`: `FAILED` or `READY`.

Do not add error messages, reports, exception objects, or pipeline execution state to `JobManifest`.

### 4.1 Manifest Lifecycle

Separate `JobResolver` responsibilities into two methods:

1. **`init_job_manifest()`** creates the manifest with RequestID, internal JobID, and `manifest_status=FAILED`. This occurs after 
the request is dequeued, before configuration and resource resolution.
2. **`resolve_job_manifest()`** populates the *same instance* with render configuration, resources, file paths, output profile,
and other existing manifest fields. After resolution succeeds, it sets `manifest_status=READY`.

`READY` means the manifest has been completely resolved and is internally valid. `FAILED` is the initial fail-safe value; there is 
no intermediate manifest state. A manifest is never passed to the rendering pipeline unless it is `READY`.

If resolution raises an exception, the manifest remains `FAILED`. Existing exception handling formats and reports the error; the 
manifest itself contains no diagnostics.

### 4.2 Validation Boundaries

- **JobResolver:** Resolves the render configuration and required resources and determines whether the manifest is READY.
- **PipelineOrchestrator:** Checks whether the current runtime can execute a READY manifest, including availability of required 
shared-memory pools. Runtime incompatibility does not change the manifest's status.
- **Render-reference validation:** A separate, currently unimplemented TODO checks cross-references among render configuration 
elements (for example, a layer referring to an undefined noise definition). It is outside the RequestID change.

The orchestrator must never set `manifest_status` or modify other manifest fields.

## 5. Server Integration

### JobResolver

Implement `init_job_manifest()` and rename the current `create_job_manifest()` resolution work to `resolve_job_manifest()`. The 
latter fills the supplied instance rather than constructing another manifest. `JobResolver` alone changes `manifest_status` to READY 
after its resolution checks succeed.

### PipelineOrchestrator

- Preserve the existing lightweight queue: enqueue the validated request dictionary without constructing a manifest. Queued 
notifications use `request_id` directly from that dictionary.
- After dequeuing a request, call `init_job_manifest()` before preparation that may fail, then retain that same manifest through 
resolution and execution. Do not add a parallel request-identity record.
- Call `JobResolver` for manifest resolution and verify `manifest_status=READY` before entering the rendering pipeline.
- Preserve the existing runtime shared-memory pool verification and exception handling.
- Obtain RequestID directly from the queued request dictionary for queued notifications, and from the relevant manifest after 
dequeue for progress, completion, warnings, and terminal errors, including preparation failures.
- Continue processing subsequent queued requests after a rejected job, as currently implemented.

### ClientProxy

Preserve existing request admission, `status_q`, `response_q`, NDJSON serialization, threading, and socket behavior. Replace its 
inline request-validation error dictionary with the shared error response definition where applicable. No changes to queueing or 
transport.

### JobControl

Continue referencing the active manifest for execution data and internal JobID. The manifest's RequestID is also available for 
client-response generation. Do not duplicate it in JobControl.

## 6. Client Integration

`RenderClient` generates RequestID when submitting each render request and includes it in the shared protocol envelope.

The client preserves the active RequestID and receives RequestID in its response signals/handlers, allowing it to distinguish 
current responses from delayed or unrelated responses. Update `RenderClient` to consume the shared response contract and pass 
RequestID through to existing UI handlers. Preserve existing render controls, busy-state protections, display behavior, completion 
handling, error presentation, and socket lifecycle, including the **unverified** warning behavior.

## 7. Verification

Verify at least:

1. After dequeue, each accepted request receives a manifest with the original RequestID and initial status FAILED.
2. Successful resolution changes that same manifest to READY; resolution errors leave it FAILED.
3. Only JobResolver mutates manifest data or status.
4. Progress, completion, warnings, queued notifications, and terminal errors return the correct RequestID using response definitions 
from `protocol.py`.
5. Errors during configuration or resource resolution retain RequestID without putting diagnostics in the manifest.
6. Multiple queued request dictionaries retain distinct RequestIDs without creating manifests before dequeue; queued notifications 
use the correct RequestID and rejecting one request does not strand later requests.
7. Runtime shared-memory incompatibility rejects execution without changing a READY manifest.
8. Repeated requests and stale responses cannot be confused, including across client restarts.
9. Malformed requests without valid RequestID are rejected at the protocol boundary.
10. `ClientProxy` validation errors with an identifiable RequestID use the shared response definition; errors lacking a valid 
RequestID remain possible.
11. Warning response RequestID is correct; warning continuation/disconnection behavior remains **unverified and deferred**.
12. Internal JobID remains private and output filenames, caching, queueing, socket behavior, and rendering behavior remain unchanged.

## 8. Completion Criteria

Every accepted render request retains its client-assigned RequestID in the queued request dictionary until dequeue; the subsequently 
initialized JobManifest retains that same RequestID. Every request-associated server-to-client response returns that exact RequestID 
and does not expose the server's internal JobID.

`JobResolver` exclusively creates, populates, and marks manifests READY after dequeue; the orchestrator only reads them and 
independently determines runtime compatibility. The existing request-dictionary queue remains unchanged. Server response formats 
are defined in `protocol.py` and reused by existing producers. Existing rendering, socket, and error-reporting behavior is 
preserved; warning lifecycle behavior remains an explicitly deferred, unverified item.
