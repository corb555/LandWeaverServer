# LandWeaver — Pixel Trace
## High-Level Design Specification

## **1. Overview**

Pixel Trace is a rendering diagnostic tool that allows users to examine how completed surfaces and individual pipeline operations affect the 
color of a selected location.

A complex LandWeaver render may involve a dozen or more compositing steps, making it difficult to determine which operation is responsible 
for a particular color or visual artifact.

By selecting a location in the preview image and launching Trace, the user can examine the actual intermediate RGB values for 
each input surface and pipeline step as produced by the rendering engine.

This provides a direct view of how colors evolve throughout the rendering process, helping users make 
informed configuration adjustments without relying on trial and error.


## 2. User Workflow

1. Right-click a location in the Render tab image.
2. Select **Set Trace Target** from the context menu.
3. The selected geographic location becomes the active trace target. The user remains in the Render tab.
4. Click the **Trace** button.
5. LandWeaver executes a standard preview render with the additional trace target parameter.
6. The preview image is updated normally.
7. The user opens the Trace tab to review the diagnostic results.
8. Continue tuning and tracing the same geographic location without selecting a new target.

Selecting a trace target does not initiate rendering or change the active tab.
Completing a Trace request does not automatically switch to the Trace tab.

## 3. Client User Interface

### 3.1 Render Tab

Add the following controls to the existing Render tab.

**Set Trace Target**

Add a context menu action to the preview image right click.

The selected image location is converted into geographic coordinates using the existing raster coordinate conversion infrastructure.

Display a small crosshair identifying the active trace target.

The target persists across configuration changes and subsequent preview and trace requests. The crosshair is shown when a target is selected or a Trace completes, and cleared when an ordinary Preview or Full Render completes. Clearing the crosshair does not clear the stored geographic target.

**Trace Button**

Add a Trace button alongside the existing Preview button.

Trace uses the existing Preview execution workflow, with the addition of the trace target in the render request.

The Trace button is disabled when no valid target has been selected or the target is outside the requested preview extent.

Ordinary Preview requests do not perform tracing, even when a trace target exists.

### 3.2 Trace Tab

Add a Trace tab using the standard LandWeaver configuration and display layout.

- **Left panel:** Read-only render configuration.
- **Right panel:** Pixel Trace results.
- Resizable splitter between panels.

The configuration panel displays the current render configuration in read-only mode. It is not a historical snapshot of the traced configuration.

The results panel contains two sections:

1. Completed input surfaces.
2. Compositing pipeline results.

The display is updated when a new Trace request completes.

## 4. Geographic Target Selection

### 4.1 Coordinate Representation

The client maintains the trace target as a geographic location using WGS84 latitude and longitude.

This allows the target to remain associated with the same geographic feature when preview position, extent or resolution changes.

The server converts the geographic location into an integer raster pixel address during job preparation.

### 4.2 Existing Infrastructure

Reuse the existing functionality in `raster_point.py`, particularly:

- `image_pixel_to_latlon()`
- `raster_pixel_to_latlon()`
- `geographic_to_fractional()`
- `fractional_to_geographic()`

The existing image coordinate conversion accounts for displayed image dimensions, raster dimensions, pixel-center positioning, affine transforms 
and coordinate reference systems.

Do not introduce independent coordinate conversion implementations.

### 4.3 Validation

The client checks whether the geographic target falls within the requested preview extent using existing preview geometry infrastructure. Disable Trace when the target is outside that extent. Reevaluate validity when preview geometry changes.

The server independently validates the target against the authoritative render geometry during job preparation. An invalid or out-of-bounds target produces an explicit error.

## 5. Render Request Protocol

### 5.1 Existing Protocol

The existing LandWeaver protocol already defines a `params` dictionary containing the serialized `RenderRequest` fields.

Extend the existing `RenderRequest` with an optional `pixel_trace` field.

Example wire request:

```yaml
msg: render_request
request_id: "12345"
params:
  config_file: render.yml
  config_dir: /project/config
  region: Colchuck
  output_suffix: _preview
  render_fraction: 0.1
  preview_center_vertical: 0.5
  preview_center_horizontal: 0.5
  pixel_trace:
    latitude: 47.4932
    longitude: -120.8314
```

The coordinates and other request values are illustrative.

### 5.2 Protocol Implementation

Update the existing protocol definitions:

- `RenderRequest`
- Request serialization and deserialization.
- `RENDER_REQUEST_SCHEMA`
- Trace coordinate validation.

The absence of a trace target indicates a normal render.

Maintain the existing request and response message types.

No new Trace-specific message type is required.

### 5.3 Completion Response

The server returns the standard `CompleteResponse`.

The existing request identifier and output path continue to identify the completed render.

The preview raster remains the primary output of the request. Pixel Trace produces an additional diagnostic file.

## 6. Server Architecture

### 6.1 Design Principles

Pixel Trace is implemented as a lightweight extension to the existing tile rendering process.

Only the render worker processing the tile containing the target pixel performs diagnostic collection.

That worker is also responsible for writing the pixel trace JSON file.

There is no requirement for additional multiprocessing coordination, diagnostic IPC messages or centralized diagnostic publication.

### 6.2 Job Preparation

Resolve the geographic target during render job preparation, after the render geometry has been established.

The resolved pixel address must use the same raster coordinate space as the tile windows used by the rendering workers.

Account for the relationship between the full raster and cropped preview geometry.

Resolve the diagnostic file path from the final raster output path during job preparation: `final_out_path.parent / "pixel_trace.json"`. Propagate the optional resolved target and complete diagnostic file path through the existing job and worker context infrastructure. The worker does not construct or infer the output directory.

### 6.3 Tile Ownership

Each render worker determines whether its assigned tile contains the target pixel.

Exactly one tile owns the target.

Use the existing tile window geometry to determine ownership. Tile boundaries must not result in duplicate ownership.

Only the owning tile creates a Pixel Trace collector.

All other tiles execute the normal rendering path.

### 6.4 Render Task Execution

The selected render task performs the following sequence:

1. Create the Pixel Trace collector for the owning tile.
2. Generate factors and surfaces normally.
3. Crop factors and surfaces to the tile interior.
4. Execute the normal compositing pipeline with the optional collector.
5. Before each executed operation, capture referenced RGB input surfaces on first use.
6. After each executed operation, capture its destination buffer or newly generated surface.
7. After `output_buffer` terminates the pipeline and the engine performs its normal final RGB conversion, capture the final output neighborhood and write `pixel_trace.json` once.
8. Return the rendered tile normally.

No additional rendering passes are required.

## 7. Pixel Neighborhood

Capture a fixed 3×3 pixel neighborhood centered on the target pixel.

The neighborhood provides a more representative view of the rendered color than a single pixel, particularly when the render includes:

- Color mottling.
- Noise.
- Terrain shading.
- Fine-scale surface variation.

The sampling neighborhood is not configurable.

Samples falling outside the owning tile's output boundary are omitted.

Represent unavailable samples as null values, preserving the 3×3 spatial arrangement.

Do not read adjacent tiles or use processing halo pixels to extend the diagnostic neighborhood.

Capture completed surfaces after cropping to the tile interior so that surface and compositing samples use the same tile-local coordinates.

## 8. Surface Capture

### 8.1 Completed Surfaces

Capture completed RGB input surfaces on first use by an executed compositing operation. Capture surfaces created within the pipeline, such as the output of `blend_surfaces`, immediately after their creation. Unused surfaces are not collected.

These surfaces include all surface generation and modification operations, including `color_mottle` and other configured modifiers.

The diagnostic values therefore represent the actual surface colors consumed by the compositing pipeline.

### 8.2 Implementation

Capture referenced surfaces in the centralized compositing execution loop, using the resolved input surface arrays after normal surface generation and halo removal. Capture each distinct input surface once, provided it remains unchanged. Pipeline-generated surfaces are captured when produced. If a surface is subsequently replaced, capture the new result for that producing step rather than silently treating it as the earlier value.

Do not instrument individual surface providers or modifiers.

No changes to `SurfaceEngine` or `surface_library.py` are anticipated.

### 8.3 Scope

Pixel Trace does not initially capture intermediate values within surface creation.

If a completed surface is identified as the source of an unexpected color, its internal configuration can be investigated through normal tuning 
and repeated traces.

This deliberately limits implementation complexity while providing useful diagnostic information.

## 9. Compositing Pipeline Capture

### 9.1 Operation Instrumentation

Capture the resulting RGB neighborhood immediately after each executed RGB-producing compositing operation.

Instrumentation belongs in the centralized pipeline execution loop in `CompositingEngine`, rather than in individual operation implementations.

Capture the actual resulting buffer or surface values. Surface-producing steps also retain their position in the ordered pipeline records.

### 9.2 Buffer Identification

Each pipeline record identifies:

- Processing step name.
- Affected buffer name.
- Resulting RGB neighborhood.

Record operations in execution order.

Each existing buffer-producing or buffer-modifying operation affects one destination buffer. Use the operation’s resolved destination (`spec.buffer` where applicable), including the existing `canvas` default. Do not inspect all buffers or compare arrays to detect changes.

A surface-producing operation such as `blend_surfaces` instead identifies its destination using `spec.output_surface`. Record that surface in the ordered pipeline with a `surface` field instead of a `buffer` field, and include its RGB neighborhood in the surfaces mapping. Each record identifies exactly one destination.

Use the actual selected output buffer for `output_buffer`, not the internal `__final_output__` alias.

Disabled operations are not executed and do not produce diagnostic records.

### 9.3 Final Output

Capture the final rendered RGB neighborhood after the normal output conversion, including applicable rounding and clipping.

The `output_buffer` record contains the final converted RGB values and identifies the selected output buffer. Capture after the engine converts the output from HWC floating-point RGB to CHW uint8, not inside the individual operation. This allows the user to compare intermediate processing values against the actual output raster.


### 9.4 Numeric Precision

Preserve intermediate RGB values at their existing processing precision.

Values outside the final displayable RGB range must not be clipped for diagnostic storage.

Display clipping is performed only when generating client-side color swatches. A sample containing non-finite RGB values is represented as `null` so the file remains valid JSON. Do not substitute invented RGB values.

## 10. Diagnostic Output

### 10.1 Output Artifact

The render worker owning the target pixel writes:

```text
pixel_trace.json
```

The file is written once by the owning render worker, immediately after the final output RGB conversion following `output_buffer`.

The diagnostic file resides alongside the rendered raster, for example `build/Yosemite/pixel_trace.json` when the preview raster is in `build/Yosemite`. Job preparation derives the complete path from the authoritative final raster path and passes it through the existing worker context.

### 10.2 JSON Structure

The diagnostic output contains:

- Target raster pixel address.
- Completed input surfaces, identified by surface name.
- Ordered pipeline records, identified by step and destination buffer or surface name.
- RGB neighborhoods.

Example:

```json
{
  "pixel": [347, 582],
  "surfaces": {
    "humid_base": [
      [[118, 124, 96], [119, 125, 97], [120, 125, 96]],
      [[117, 123, 95], [118, 124, 96], [119, 124, 97]],
      [[118, 125, 96], [119, 124, 95], [120, 126, 97]]
    ],
    "humid_vegetation": [
      [[92, 110, 72], [93, 111, 73], [94, 112, 74]],
      [[91, 109, 71], [92, 110, 72], [93, 111, 73]],
      [[92, 110, 72], [93, 111, 73], [94, 112, 74]]
    ]
  },
  "pipeline": [
    {
      "name": "Humid Vegetation",
      "buffer": "humid",
      "rgb": [
        [[92, 110, 72], [93, 111, 73], [94, 112, 74]],
        [[91, 109, 71], [92, 110, 72], [93, 111, 73]],
        [[92, 110, 72], [93, 111, 73], [94, 112, 74]]
      ]
    }
  ]
}
```

Pixel coordinates are zero-based column and row. The diagnostic pixel address uses the resolved render-grid coordinate space.

RGB neighborhoods are organized as three rows containing three RGB samples each.

Surface-producing steps use `surface` instead of `buffer` in their pipeline record (for example, `"surface": "humid_composite"`). The surfaces mapping contains the collected named surfaces; ordered pipeline records preserve each surface creation result. The example values are illustrative.

### 10.3 Excluded Information

The JSON file does not contain:

- Rendering configuration.
- Operation parameters.
- Factor values.
- Noise parameters.
- Surface modifier parameters.
- Performance measurements.
- Redundant rendering metadata.

The client already has the rendering configuration and displays it separately.

### 10.4 Artifact Lifecycle

Pixel Trace output is a diagnostic artifact, not a transactional rendering product.

The selected worker writes the diagnostic file independently of other render workers.

There is no requirement to delay JSON creation until every tile has completed successfully.

If another tile fails after the diagnostic file is written, the trace file may remain available.

Remove the previous diagnostic file during job preparation before dispatching a new Trace render. Ordinary renders do not remove or replace the trace file. The client loads the file only for the corresponding successful Trace response. Missing or unreadable output is reported explicitly, without presenting earlier results as new.

Do not introduce transactional publication, diagnostic IPC packets or additional multiprocessing synchronization solely for Pixel Trace.

## 11. Trace Results Display

### 11.1 Configuration Panel

The left panel displays the current render configuration in read-only mode. Reuse existing LandWeaver configuration display components and their existing read-only support where possible.

No configuration snapshot or history management is required. The results represent the most recent completed Trace, not necessarily the current configuration. Clearly distinguish these two in the display.

### 11.2 Input Surfaces

Display the completed input surfaces in a compact grid.

Each surface displays:

- Surface name.
- Enlarged 3×3 RGB swatch.
- Central pixel RGB values.

Include captured RGB input surfaces and surfaces generated during the executed pipeline. Do not display unused surfaces.

Surface names are obtained dynamically from the diagnostic output.

### 11.3 Pipeline Results

Display compositing pipeline results in a table.

The first column identifies the processing step.

The remaining columns identify the named compositing buffers.

Generate buffer columns dynamically rather than hardcoding specific buffer names.

Example:

| Step             | canvas     | humid      |
|------------------|------------|------------|
| Create Canvas    | RGB swatch |            |
| Humid Buffer     |            | RGB swatch |
| Humid Vegetation |            | RGB swatch |
| Climate Blend    | RGB swatch |            |
| Terrain Shading  | RGB swatch |            |
| Output           | RGB swatch |            |

Only buffers affected by a processing step display a swatch in that row.

Unmodified buffer cells remain empty. Surface-producing steps retain their row in execution order; show the named output surface and its swatch in the step cell or an adjacent surface-result area, without creating a fictitious buffer column.

Pipeline steps appear in execution order.

### 11.4 Color Swatches

Each swatch displays the 3×3 pixel neighborhood as nine enlarged color squares without interpolation.

The central pixel RGB values appear beneath the swatch.

A tooltip provides the individual RGB values of all available samples.

Unavailable samples have a distinct empty or neutral appearance.

Intermediate values outside the displayable RGB range are clipped for swatch display only. The original diagnostic values remain available.

## 12. Trace Lifecycle

| Event                   | Behavior                                                                  |
|-------------------------|---------------------------------------------------------------------------|
| Set Trace Target        | Update target without rendering.                                          |
| Configuration change    | Retain geographic target and previous trace results.                      |
| Ordinary Preview        | Update preview, clear crosshair, retain target and trace results.          |
| Full Render             | Update image, clear crosshair, retain target and trace results.            |
| Trace request           | Execute standard Preview with trace target.                               |
| Successful Trace        | Update preview and trace results; show crosshair at the target.            |
| Failed Trace            | Report the failure without presenting previous results as new.            |
| Preview geometry change | Retain geographic target and reevaluate whether it is within the preview. |
| Profile change          | Clear target and trace results.                                           |

The active tab remains unchanged throughout the request lifecycle.

The client associates displayed diagnostic results with the render request that produced them. The configuration panel remains a read-only view of the current configuration, independent of the last trace results.

No trace history management is required.

## 13. Relationship to Existing Inspect Functionality

Pixel Trace and Inspect serve different purposes.

Inspect examines configured source raster values and approximate factor calculations at a geographic location.

Its existing implementation intentionally excludes noise, gamma and other spatial shaping. Its configured source region may differ from the region 
of the rendered image.

Inspect also presents the sampled displayed image color and the calculated palette blend color, allowing direct comparison without a new render. Pixel Trace examines the actual intermediate RGB values for each executed step produced by the renderer.

| Capability                      | Inspect              | Pixel Trace             |
|---------------------------------|----------------------|-------------------------|
| Primary purpose                 | Source-data analysis | Rendered color analysis |
| Execution                       | Client               | Server render worker    |
| Geographic target               | Yes                  | Yes                     |
| New render required             | No                   | Yes                     |
| Source raster values            | Yes                  | No                      |
| Approximate factor calculations | Yes                  | No                      |
| Completed surface RGB           | No                   | Yes                     |
| Sampled displayed image RGB     | Yes                  | No                      |
| Actual pipeline RGB             | No                   | Yes                     |
| Buffer-specific results         | No                   | Yes                     |

Retain Inspect as a separate tool.

Do not extend its approximate calculations to simulate the complete rendering pipeline.

Reuse geographic coordinate conversion functionality where appropriate.

## 14. Expected Implementation Areas

### Server

| Component               | Responsibility                                                       |
|-------------------------|----------------------------------------------------------------------|
| `protocol.py`           | Extend RenderRequest and request validation.                         |
| `job_resolver.py`       | Resolve geographic target into render-grid pixel coordinates.        |
| Job and worker contexts | Propagate resolved target and diagnostic output location.            |
| `render_task.py`        | Identify owning tile and initialize optional collector.     |
| `compositing_engine.py` | Capture surfaces, pipeline destinations and final RGB; write JSON from the owning worker. |
| `pixel_trace.py`        | New lightweight neighborhood collector and JSON serialization.       |

### Client

| Component                   | Responsibility                                                 |
|-----------------------------|----------------------------------------------------------------|
| Preview image context menu  | Set Trace Target action.                                       |
| `raster_point.py`           | Reuse existing geographic coordinate conversion.               |
| Render tab                  | Maintain target, display crosshair and provide Trace button.   |
| Render request submission   | Include optional trace target.                                 |
| Preview completion handling | Load associated diagnostic results.                            |
| Trace tab                   | Display read-only configuration and visual diagnostic results. |

The following components should not require diagnostic-specific changes:

- Surface engine.
- Surface library.
- Compositing library.
- Factor engine.
- Raster writer.
- Multiprocessing result packets.
- Centralized output publication.

The normal job preparation infrastructure may require changes to propagate the target through existing worker contexts.

Exact file-level changes will be determined during implementation.

## 15. Performance Requirements

Pixel Trace must introduce negligible overhead into preview rendering.

- Only one tile performs diagnostic collection.
- Each capture samples a maximum of nine RGB pixels.
- No additional raster reads are required.
- No additional rendering passes are required.
- No complete intermediate arrays are copied.
- No adjacent tiles are accessed.
- No additional multiprocessing result messages are required.
- JSON output is written once by the owning worker.
- Normal rendering remains effectively unaffected.

The collector must not alter rendering calculations or intermediate arrays.

## 16. Implementation Phases

### Phase 1 — Render Tab 

- Extend the existing render request protocol.
- Add Set Trace Target to the preview context menu.
- Reuse geographic coordinate conversion functionality.
- Maintain and display the selected target.
- Add the Trace button.
- Extend the existing Preview request workflow.
- Load completed diagnostic results for the corresponding Trace request.
- Implement client target validation and crosshair lifecycle.


### Phase 2 — Protocol and Server Infrastructure

- Implement geographic target validation and pixel resolution.
- Propagate target information through existing worker contexts.
- Implement the neighborhood collector.
- Identify the owning render tile.
- Capture referenced input surfaces on first use and pipeline-generated surfaces after creation.
- Instrument compositing pipeline execution.
- Capture final output RGB.
- Write diagnostic JSON directly from the owning worker.

Phase 2 should be independently testable using the JSON artifact without requiring the Trace tab.


### Phase 3 — Trace Tab

- Implement the standard split-panel layout.
- Display the read-only configuration.
- Display completed input surfaces.
- Display pipeline results with dynamic buffer columns.
- Implement 3×3 color swatches and RGB tooltips.

### Phase 4 — Validation and Dogfooding

- Verify traced and untraced previews produce identical rendered output.
- Verify geographic target resolution.
- Verify target persistence across preview geometry changes.
- Verify tile ownership and neighborhood clipping.
- Verify surface capture after all modifiers, first-use collection and pipeline-generated surfaces.
- Verify surface-producing steps remain visible in pipeline order.
- Verify default buffer and selected output buffer identification.
- Verify pipeline execution order and buffer identification.
- Verify final output RGB against the rendered raster.
- Verify diagnostic file creation by the owning worker.
- Verify stale diagnostic files are not presented as new results.
- Verify the read-only current configuration and crosshair lifecycle.
- Verify non-finite samples serialize as valid JSON null values.
- Measure trace overhead.
- Use the Colchuck Lake forest color issue as the initial practical diagnostic test.

## 17. Out of Scope

- Multiple simultaneous trace targets.
- Configurable neighborhood dimensions.
- Intermediate surface modifier inspection.
- Factor and scalar intermediate inspection.
- Trace history management.
- Diagnostic comparison between multiple render requests.
- Additional rendering algorithms.
- Client-side reproduction of server rendering calculations.
- Diagnostic-specific multiprocessing result messages.
- Transactional diagnostic artifact publication.
- Coordination with the raster writer.
- Client-side Photo Finish instrumentation.

## 18. Architectural Principles

- Extend the existing Preview workflow.
- Capture actual rendering results.
- Reuse existing coordinate conversion and protocol infrastructure.
- Collect diagnostic information only where needed.
- Use the owning render worker as the single diagnostic file writer.
- Keep diagnostic collection independent of individual rendering operations.
- Maintain one canonical request and diagnostic format.
- Introduce no new external dependencies.
- Preserve existing rendering behavior when tracing is not requested.
- Favor straightforward diagnostic functionality over generalized infrastructure.

## 19. Remaining Implementation Decisions

Confirm the following during implementation:

- Existing job context propagation points.
- Pixel address conversion between preview and full-raster tile coordinates.
- Confirm destination resolution for existing compositing operation types.
- Handling of any cached or dynamically generated surfaces.
- Reuse of existing client preview extent validation and read-only configuration components.

These decisions should use existing LandWeaver conventions wherever applicable and should not expand the scope into a generalized diagnostic subsystem.
