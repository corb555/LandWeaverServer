# Config History — Auto Preview

## 1. Purpose

GeoFramework provides a YAML editing workflow with section editing, validation, Save, Revert, and persistent configuration history.

LandWeaver uses GeoFramework's shared YAML editor to navigate configuration history through Back, Forward, and the History List.

The Auto Preview feature automatically generates a new preview when the user saves a configuration or selects a different historical configuration.

The objectives are to:

- Generate previews automatically after successful configuration changes.
- Allow rapid history navigation without rendering intermediate configurations.
- Prevent queued render requests from unintentionally reading a modified configuration during normal operation.
- Prevent stale or unrelated render results from being displayed.
- Ensure rendering failures never leave the editor permanently locked.

Auto Preview is a LandWeaver responsibility. GeoFramework remains independent of rendering.

## 2. LandWeaver Preview

RenderTab and BuildTab both use GeoFramework's shared YAML editor and benefit from configuration history.

RenderTab additionally integrates configuration changes with automatic preview generation.

### 2.1 Automatic preview triggers

RenderTab requests an automatic preview after:

- Successful Save.
- Successful Back.
- Successful Forward.
- Successful History List selection of a different configuration.

Ordinary section navigation, DETAILS/FULL switching, failed Saves, and failed history restoration do not trigger previews.

Opening an existing configuration does not automatically trigger a preview. Auto Preview begins with subsequent successful configuration changes.

When a successful configuration change occurs, the previously displayed preview is cleared immediately.

`medium` previews generally complete in under two seconds, so they are regenerated rather than retrieved from a persistent preview cache.

### 2.2 GeoFramework event contract

GeoFramework exposes a configuration-change notification, conceptually:

```python
configuration_changed(config_id: str)
```

The notification is emitted only after an operation successfully changes the authoritative saved configuration.

This includes Save and successful history restoration to a different configuration.

GeoFramework does not initiate previews or manage rendering state.

RenderTab subscribes to the notification and is responsible for:

1. Clearing the existing preview.
2. Invalidating any pending debounce timer.
3. Scheduling a new preview.
4. Managing the preview lifecycle.

The event provides the ConfigID associated with the newly selected configuration.

RenderTab does not need separate preview-triggering logic for Save, Back, Forward, or History List.

### 2.3 Debounced navigation

Users must be able to navigate rapidly through history without generating a preview for every intermediate configuration.

For example:

```text
Back → Back → Back → Pause → Preview
```

Each Back/Forward operation immediately restores the selected configuration to the standard YAML file and updates GeoFramework's current ConfigID.

After each successful configuration change, RenderTab restarts the debounce timer.

Only when navigation stops for the configured interval does RenderTab initiate a preview for the final configuration.

The initial debounce interval is 300 milliseconds.

During debouncing, history navigation and editing remain enabled.

A subsequent successful configuration change invalidates the previous pending preview and restarts the timer.

Failed operations do not restart the timer or trigger previews.

Before submitting a preview, RenderTab verifies that the scheduled ConfigID still matches GeoFramework's current ConfigID.

### 2.4 Preview locking

The render server accepts a request by placing it into a queue. A separate worker later dequeues the request and opens the standard YAML configuration file.

Consequently, the standard YAML file must not be modified while an active submitted preview request is outstanding.

Immediately before submitting a preview, RenderTab locks configuration-changing operations.

While locked:

- Save and Revert are disabled.
- Back, Forward, and History List selection are disabled.
- YAML and form editing are disabled.
- Section and subsection navigation may also be disabled for UI consistency.

The lock must prevent configuration-file changes initiated programmatically as well as through the user interface.

Read-only operations that cannot modify the configuration file do not inherently require locking.

The lock remains active until the matching preview reaches a confirmed terminal state or the user explicitly aborts the client-side wait.

Only one preview request may be outstanding for a particular standard YAML configuration file.

### 2.5 Preview lifecycle

The normal lifecycle is:

1. The user saves or navigates configuration history.
2. GeoFramework successfully commits the configuration change and emits `configuration_changed(config_id)`.
3. RenderTab clears the existing preview.
4. RenderTab starts or restarts the debounce timer.
5. When the timer expires, RenderTab verifies the ConfigID.
6. RenderTab locks configuration-changing operations.
7. RenderTab generates a new PreviewID.
8. RenderTab submits the preview request.
9. The worker dequeues the request, reads the standard YAML file, and renders the image.
10. RenderTab receives a matching successful result.
11. RenderTab displays the new preview and unlocks the editor.

A matching explicit failure also terminates the request and unlocks editing, but does not display a preview.

All error paths must release the lock when the client has reached a terminal outcome.

### 2.6 ConfigID and PreviewID

Each preview request carries two identifiers.

**ConfigID**

- Assigned by GeoFramework.
- Identifies the saved configuration selected for rendering.
- Remains stable across multiple previews of the same configuration.
- Changes on Save or when history navigation selects a different configuration.

**PreviewID**

- Assigned by LandWeaver.
- Identifies one individual preview request.
- Distinguishes multiple previews of the same configuration.
- Must not repeat across application restarts in a way that could cause late results to be accepted.

A UUID is suitable for PreviewID generation.

For example:

```text
Region: Sedona
Output_suffix: _biome_prev_<config_id>_<preview_id>
```

Both identifiers are embedded in the output filename.

When a render response arrives, RenderTab checks that both ConfigID and PreviewID match the active request before accepting the result.

A response with missing, incorrect, expired, or invalidated identifiers must not:

- Replace the displayed preview.
- Unlock an unrelated active request.
- Change the current preview lifecycle state.

### 2.7 Timeout and Abort Preview

A preview request may fail to complete because of server failure, queue problems, worker failure, or lost communication.

RenderTab must not leave the editor permanently locked.

A configurable timeout, initially 60 seconds, detects requests that have not completed within the expected period.

When a timeout occurs:

1. Display a timeout error.
2. Offer an **Abort Preview** action.
3. Keep the configuration protected until the user aborts or a matching terminal response arrives.

When the user selects Abort Preview:

1. Invalidate the outstanding PreviewID.
2. End the client-side wait.
3. Unlock the editor without requiring server acknowledgment.
4. Allow configuration editing and history navigation to resume.
5. Ignore any late response belonging to the aborted request.

Abort Preview is a client-side recovery operation. It does not guarantee that the queued or running server operation has stopped.

#### Accepted limitation after Abort Preview

The server reads the standard YAML file when the worker dequeues the request, not when RenderTab submits it.

After a client-side abort, the user may modify the standard YAML file before the abandoned request is processed.

Consequently, an abandoned preview may read a newer configuration than the one originally requested.

This is an accepted limitation for disposable previews.

The result remains invalid because its PreviewID was invalidated, and it must never replace the current preview or unlock a subsequent request.

Abort Preview does not provide server-side cancellation or immutable configuration snapshots.

### 2.8 Preview state management

RenderTab manages a small preview lifecycle state machine.

| State | Configuration editing | Behavior |
|---|---|---|
| Idle | Enabled | No pending preview |
| Debouncing | Enabled | Timer waiting for final configuration |
| Submitted / Rendering | Locked | Waiting for matching result |
| Timed out | Locked | Error displayed; Abort Preview available |
| Aborted | Enabled | Outstanding PreviewID invalidated; late responses ignored |

Successful completion or explicit failure returns the preview lifecycle to Idle and releases the lock.

A successful configuration change during Debouncing restarts the timer without submitting an intermediate preview.

A failed submission must release any lock acquired before submission.

All locking and unlocking is controlled by the preview lifecycle, rather than individual UI callbacks.

## 3. LandWeaver Responsibilities

LandWeaver:

- Subscribes to GeoFramework's successful configuration-change notification.
- Reads and verifies the current ConfigID.
- Assigns unique PreviewIDs.
- Triggers automatic previews after successful configuration operations.
- Debounces rapid history navigation.
- Clears outdated preview images.
- Locks configuration-changing operations while previews are outstanding.
- Submits preview requests.
- Checks response ConfigIDs and PreviewIDs.
- Displays matching completed previews.
- Handles preview failure, timeout, abort, and unlocking.

GeoFramework continues to own YAML validation, Save, Revert, history persistence, history restoration, and ConfigID assignment.

## 4. Implementation Plan

### Step 1 — Configuration events and debouncing

- Add the successful configuration-change notification to GeoFramework.
- Connect RenderTab to the notification.
- Clear the displayed preview after configuration changes.
- Implement the 300-millisecond debounce timer.
- Verify that repeated history navigation produces only one pending preview.
- Verify that failed operations do not trigger previews.

Do not enable automatic request submission until the preview lock is available.

### Step 2 — Preview request identity

- Generate a unique PreviewID for each request.
- Capture the current ConfigID.
- Include both identifiers in the preview request and output filename.
- Match responses against the active request.
- Reject stale, unrelated, and aborted responses.

### Step 3 — Preview locking and recovery

- Implement configuration-changing operation locks.
- Integrate locking with request submission and terminal responses.
- Add the configurable timeout.
- Add Abort Preview.
- Verify that a failed request or aborted wait cannot leave the editor locked.
- Enable automatic preview submission once the lock is operational.

### Step 4 — Integration and negative-path testing

Test the complete workflow:

- Save triggers one preview.
- Rapid Back/Forward navigation triggers only the final preview.
- Failed Save and failed history restoration do not trigger previews.
- Configuration editing remains enabled while debouncing.
- Configuration editing is disabled while a preview request is outstanding.
- Matching success displays the image and unlocks editing.
- Matching failure unlocks editing without displaying an image.
- Stale or mismatched responses are ignored.
- Timeout offers Abort Preview.
- Abort Preview unlocks editing without server acknowledgment.
- Late responses after an abort are ignored.
- A new preview following an abort cannot be confused with the abandoned preview.
- Preview failures do not interfere with GeoFramework configuration history.

The feature is complete when successful configuration changes reliably produce previews, rapid history navigation remains responsive, stale results cannot be displayed, 
and preview failures cannot permanently lock the editor.