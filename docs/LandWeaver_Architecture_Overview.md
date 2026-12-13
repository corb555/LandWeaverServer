# LandWeaver — High-Level Architecture

## 1. Purpose

LandWeaver produces high-quality naturalistic terrain imagery from prepared geographic data. Its architecture separates geographic data preparation, 
rendering orchestration, and numerical compositing so that each can evolve independently.

The central design principle is **separate orchestration from implementation, and resolve complexity at the appropriate system boundary**. The 
rendering engine is intentionally unaware of geographic profiles, coordinate reference systems (CRS), original data sources, and the mechanics of
multiprocessing.

## 2. System overview

```mermaid
flowchart TD
    A[Geographic data sources] --> B[LiteBuild data preparation pipeline]
    P[Profile-specific build configuration] --> B
    B --> C[Prepared, normalized raster factors]
    U[LandWeaver client / GUI] -->|Launch data preparation| B
    U -->|Rendering job description| S[LandWeaverServer]
    S -->|Progress and ETA| U
    S -->|Output filename or error| U
    S --> F[Rendered output file]
    C --> S
    R[Rendering pipeline configuration] --> S
    S --> W[Tile scheduling and worker processes]
    W --> E[Array-based rendering engine]
    E --> O[Rendered tiles]
    O --> S
```

The system has two distinct pipelines:

- **LiteBuild data preparation pipeline:** converts heterogeneous geographic inputs into prepared, normalized raster factors for rendering.
- **LandWeaver rendering pipeline:** combines prepared factors into rendered terrain imagery through a configured sequence of compositing operations.

The client coordinates both workflows: it launches LiteBuild for data preparation and submits rendering jobs to LandWeaverServer. The server manages rendering execution and creates the output file; the rendering engine performs array mathematics.

## 3. LiteBuild data preparation pipeline

LiteBuild is a general-purpose, configuration-driven build orchestrator. It manages dependencies, parameters, execution and build state. The geographic 
processing tools invoked by LiteBuild implement the actual transformations; LiteBuild itself does not need to understand cartography.

The LandWeaver client launches LiteBuild directly. LandWeaverServer does not launch or orchestrate LiteBuild; it consumes the prepared raster artifacts.

The preparation pipeline is responsible for resolving geographic variability before rendering:

- Selecting input data sources and applying profile-specific rules.
- Establishing the target CRS, extent, resolution and raster alignment.
- Transforming, clipping, rasterizing and normalizing source data as required.
- Computing expensive terrain and other static factors before rendering.
- Producing prepared raster artifacts with consistent spatial alignment and defined value semantics.

A profile may represent a small area at one-meter resolution, a larger area at ten-meter resolution, or a regional extent at one hundred meters. 
These differences belong to data preparation, not the rendering algorithms.

The preparation pipeline can be expensive because its work is performed ahead of rendering and its outputs can be reused. Changing rendering parameters 
does not inherently require repeating geographic preprocessing. Changes to inputs or build parameters are handled through LiteBuild's dependency 
and build-state mechanisms.

## 4. Prepared-data contract

The boundary between preparation and rendering is a set of prepared raster factors. The server makes the appropriate tile windows of these factors 
available to the rendering engine.

At the compositing boundary, the computational model consists of two-dimensional, tile-sized NumPy arrays. Corresponding array positions represent 
corresponding spatial samples. Factors have defined numerical meanings appropriate to the operations that consume them.

| Resolved before compositing                     | Required by compositing                      |
|-------------------------------------------------|----------------------------------------------|
| Source selection and source-specific rules      | Prepared factor values                       |
| CRS and geographic extent                       | Aligned array positions                      |
| Resolution and spatial alignment                | Consistent array dimensions                  |
| Profile-specific processing                     | Operation parameters and numerical semantics |
| Raster file access and execution infrastructure | Current surface and factor arrays            |

This is a logical data contract, not a specification of raster file formats, array dtypes, nodata handling, channel representation or wire serialization. 
Those details belong to the corresponding technical contracts.

## 5. LandWeaver client/server architecture

### Client

The LandWeaver client provides an interface for configuring rendering parameters, launching LiteBuild data preparation jobs, submitting rendering jobs, monitoring progress, and reviewing results. LiteBuild is launched by the client, not by LandWeaverServer.

The client communicates with LandWeaverServer through a simple interface:

- Submit a concise job description.
- Receive progress updates, including completion percentage and estimated time remaining.
- Receive the output filename on successful completion, or failure information.

The client has no knowledge of the internal execution of data preparation or rendering jobs. LiteBuild orchestrates data preparation tools, such as data extraction, GDAL and Rayshader. Terrain compositing, tile scheduling, multiprocessing and shared memory management are entirely encapsulated within LandWeaverServer.

### Server

LandWeaverServer owns rendering execution. Its orchestration responsibilities include preparing access to the required rendering inputs, 
dividing work into tiles, scheduling worker processes, managing shared memory and aggregating progress and results.

The server processes rendering inputs one tile at a time per worker, allowing multi-gigabyte raster files to be handled without requiring full-raster compositing arrays. Parallel workers can process multiple tiles concurrently.

The server assembles the rendered tiles into the output file and returns its filename in the successful job response. Rendered imagery is not embedded in the job response.

The multiprocessing architecture is an execution detail. The rendering implementation does not need to know whether it runs in one process or many, 
or whether its input arrays are backed by shared memory.

### Client/server contract

```mermaid
sequenceDiagram
    participant C as LandWeaver client
    participant S as LandWeaverServer
    participant W as Rendering workers
    C->>S: Submit job description
    S->>W: Schedule tile rendering
    loop While work is in progress
        W-->>S: Work progress
        S-->>C: Progress percentage and ETA
    end
    W-->>S: Rendering results
    alt Rendering succeeds
        S->>S: Finalize output file
        S-->>C: Output filename
    else Rendering fails
        S-->>C: Failure information
    end
```

The interface follows a conventional job-processing model: **submit work, observe progress, receive a result**. The result identifies the server-generated output file. LiteBuild execution is separate from this rendering protocol. The diagram describes logical interactions rather than a specific transport, message schema or scheduling protocol.

## 6. LandWeaver rendering pipeline

The rendering pipeline is an ordered, configuration-driven sequence of compositing operations. Conceptually, steps follow this pattern:

```python
comp_op(factor, surface)
```

A factor supplies prepared numerical values. The surface represents the current rendering state. The composite operation combines the factor with the surface 
according to its configured numerical behavior.

Conceptually:

```text
Initial surface
    + Factor A → Compositing operation A → Updated surface
    + Factor B → Compositing operation B → Updated surface
    + Factor C → Compositing operation C → Final surface
```

The pipeline determines which operations are performed and in what order. The individual operations implement the mathematics. A compositing operation 
has no need to understand:

- Geographic profiles, CRS, geographic extents or original source datasets.
- Client/server messaging or job lifecycle.
- Worker scheduling, multiprocessing or shared memory ownership.
- The larger workflow in which it is being executed.

Adding or improving a compositing operation should not require redesigning the rendering orchestration. Changing the configured order of operations 
should not require rewriting the operations themselves.

## 7. Performance architecture

LandWeaverServer targets **25 milliseconds per tile**. The target is a performance objective, not a claim that every current rendering configuration meets it.

The architectural approach is to keep the rendering hot path uniform and minimize the work repeated for each tile:

- Resolve geographic transformations and profile-dependent processing in data preparation.
- Precompute reusable static factors where appropriate.
- Present prepared tile windows as arrays rather than heterogeneous geographic inputs.
- Process raster data in tile-sized units so the compositing working set does not scale directly with the total raster size.
- Use multiprocessing and shared memory at the server orchestration level, without introducing execution-environment dependencies into compositing algorithms.
- Measure individual operations and orchestration overhead separately.

A tile from a one-meter profile and a tile from a one-hundred-meter profile are the same kind of computational problem once their inputs are prepared. Actual processing cost can still vary with the configured operations and their parameters.

The performance target should be evaluated with a clearly defined measurement boundary, distinguishing numerical compositing time from input preparation, scheduling, encoding and output costs where applicable.

## 8. Architectural responsibilities

| Component                                | Owns                                                                                          | Does not own                                                                            |
|------------------------------------------|-----------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------|
| LiteBuild                                | Build dependencies, execution and state                                                       | Geographic processing algorithms                                                        |
| Data preparation tools and configuration | Source selection, geographic normalization and factor generation                              | Rendering orchestration and compositing                                                 |
| LandWeaver client                        | LiteBuild launch, rendering job submission, progress presentation and result handling         | Geographic processing algorithms, rendering implementation and worker management        |
| LandWeaverServer orchestration           | Rendering execution, tile scheduling, multiprocessing, shared memory and output file creation | LiteBuild execution, geographic data preparation and individual compositing mathematics |
| Rendering pipeline                       | Configured sequence of compositing operations                                                 | Geographic data preparation and process management                                      |
| Compositing operations                   | Numerical transformations of factors and surfaces                                             | Profiles, CRS, workflow and execution infrastructure                                    |

## 9. Architectural invariants

- Keep geographic knowledge out of the rendering engine.
- Keep LiteBuild execution under client control, outside LandWeaverServer.
- Preserve tile-based rendering and server ownership of output file creation; return the output filename through the job interface.
- Keep rendering mathematics out of client/server and multiprocessing orchestration.
- Use explicit, canonical configuration and well-defined data contracts rather than inferred configuration or silent fallbacks.
- Preserve the common factor/surface operation model as new rendering capabilities are introduced.
- Keep component internals replaceable without unnecessary changes to consumers.
- Treat interface changes as deliberate cross-component decisions; allow implementations to evolve independently behind those interfaces.

## 10. Development and evolution

The architecture supports an iterative  development model: improve the software, use it for real cartographic work, identify friction or opportunities, and improve it again.

Upfront design concentrates on component boundaries and contracts rather than predicting every future feature. For example, adding ETA to the existing job progress interface required changes to the server, client and GUI, but did not require redesigning the rendering algorithms or the data preparation pipeline.

Similarly, a new shading algorithm, a better geographic preparation method or a revised multiprocessing strategy can be developed within its own architectural boundary. This keeps individual changes understandable and independently testable, including when implementation is performed by AI coding assistants.

The guiding objective is to **make change inexpensive without making interfaces ambiguous**. Sophisticated cartography should emerge from sophisticated data preparation and compositing algorithms, while the orchestration and execution contracts remain conventional and predictable.

---

*Scope: This overview describes the conceptual architecture. It is not a source-code audit or a detailed protocol, file format, configuration schema or performance benchmark specification.*
