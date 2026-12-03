

## **LandWeaver Server**

A high-performance background service for multi-layer spatial compositing. It uses a **Client/Server** architecture over
a Unix Domain Socket. The client edits configuration settings in a YAML file.  To render a raster, the client sends a request to 
the daemon, which then processes the request and generates the output raster using the specified configuration file.
The Server caches data in shared memory (SHM) to improve performance and stays alive as a Daemon to improve performance.

The Server has two major components:

### The Pipeline Engine
The Pipeline Orchestrator reads the config, creates and manages shmem, queues, and
   processes, manages handoffs between the rendering processes. THe pipeline is generally 
unaware of rendering details.

### The Rendering system. 
   The Rendering system has three pieces: 
* The Reader reads in required data
* The Renderer follows config instructions
   to create and blend layers
* The Writer outputs
   the final blocks to disk. 

The Renderer is generally unaware of the multiprocessing, shmem, and queueing. 

## **Pipeline Overview **

* **Persistent Worker Pool:**  Workers (Readers, Renderers,
  Writer) stay alive for the life of the service.
* **Zero-Copy SHM Pipeline:** Data flows from disk to GDAL to Shared Memory slots using precise slicing (
  `out=shm_buffer[0, :h, :w]`). This
  eliminates NumPy copies and allows ~30ms/tile throughput.
* **Config Driven Pipeline:** Engines (Logic) are separated from Config (YAML/QML). Workers re-instantiate math engines
  locally only when configuration hashes change.
* **Granular Hashing:** The system tracks three distinct hashes to trigger surgical engine rebuilds:
    1. **Geography Hash:** (Files/Paths) Triggers SHM Registry purges.
    2. **Logic Hash:** (Factor Math/YAML) Triggers `FactorEngine` rebuilds.
    3. **Style Hash:** (Colors/QML/Pipeline) Triggers `SurfaceEngine` and LUT updates.

## **Rendering Overview **

### 1. Compositing Pipeline

The system is driven by a user configured compositing sequence:

* **Dynamic Data Sources:** Ingest any raster data (DEM, Precipitation, Forest Height, Lithology) and
  define custom transformation policies.
* **Logical Blending:** A library of atomic operations including `blend_surfaces`, `alpha_over`, and
  `blend_buffers` for sophisticated transitions.
* **Programmable Shading:** Multiplicative hillshade application with highlight/shadow protection logic to
  preserve color vibrancy and "clean" midtones in topographic relief.

### 2. Factor Library

Factors act as the control signals for the entire render, conditioned from physical sources into 0..1 masks:

* **Apparent Elevation Logic:** Procedural displacement of elevation and moisture inputs to create natural,
  wandering biome contacts and eliminate artificial "bathtub rings."
* **Sensitivity-Weighted Shaping:** Per-factor Scale, Bias, Contrast, and Sensitivity (Gamma) controls to
  tune the "threshold" and "lushness" of environmental transitions.
* **Topological Precedence:** A priority-based "Melt and Claim" system that ensures high-precedence
  features (like Water or Rock) correctly carve through lower-precedence materials (like Forest).

### 3. Surface Library

Surfaces are the "Materials" of the map, synthesized as RGB data through various providers:

* **Ramp Synthesis:** Samples 1D color ramps using  meters (`elev_m`) for sub-pixel precision,
  eliminating the banding and data loss of traditional 8-bit normalization.
* **Hue Perturbation (Mottle):** Noise-driven RGB hue shifting that adds tactile "surface tooth" and
  geological grit to otherwise flat digital gradients.
* **Geometry Cleanup:** Discrete categorical and continuous data are **materialized** into smooth probability fields,
  turning blocky 30m pixels into elegant, rounded curves.
* **Synthesis & Naturalization:** High-frequency procedural noise is injected to create "clumpy" vegetation, "patchy"
  mineral deposits, and "rippling" water surfaces, simulating the non-uniformity found in nature.

### 4. Noise Library

The engine features a highly configurable noise library for creating unique organic textures:

* **Weighted Gaussian Sigmas:** Define noise profiles using multiple scales of Gaussian-filtered white noise.
  This allows for the blending of high-frequency "grit" and "fuzz" with large, sweeping organic masses.
* **Anisotropic Stretch:** Apply directional stretch parameters to simulate flowing water, sedimentary rock
  layers, or wind-swept vegetation patterns.
* **Real-time Calibration:** Designed for iterative design, allowing users to tune frequency response and
  weights to match specific geological or biological characteristics.

# Sample pipeline snippet:

```YAML

pipeline:
  - desc: Create arid_composite with ARID_BASE and ARID_RED_BASE using lithology mask
    name: Arid Composite Surface
    enabled: true
    op: blend_surfaces
    factor: lith
    input_surfaces: [arid_base, arid_red_base]
    output_surface: arid_composite

  - desc: Create Canvas with the ARID_COMPOSITE surface
    name: Arid Composite Buffer 
    enabled: true
    op: create_buffer
    input_surfaces: [arid_composite]

  - desc: Add ARID_VEGETATION to the arid region using the forest mask
    name: Arid Vegetation
    enabled: true
    op: blend_overlay
    factor: forest
    input_surfaces: [arid_vegetation]
    scale: 1.1
    contrast: 0.0

  - desc: OUTPUT BUFFER AND STOP
    name: Output
    enabled: false
    op: output_buffer
    buffer: canvas

  - desc: Create humid_composite with HUMID_BASE and ARID_RED_BASE using lithology mask
    enabled: true
    name: Humid Composite Surface
    op: blend_surfaces
    factor: lith
    scale: 1.0
    input_surfaces: [humid_base, arid_red_base]
    output_surface: humid_composite

  - desc: Create the humid buffer with HUMID_COMPOSITE
    name: Humid Composite Buffer
    enabled: true
    op: create_buffer
    input_surfaces: [humid_composite]
    buffer: humid

  - desc: Add humid vegetation to the humid buffer using the forest mask
    name: Humid Vegetation
    enabled: true
    op: blend_overlay
    factor: forest
    scale: 1.1
    contrast: 0.8
    bias: -0.10
    input_surfaces: [humid_vegetation]
    buffer: humid

```

Process Topology:

- 1 Orchestrator
- N Reader processes
- N Renderer/Worker processes
- 1 Raster Writer

Core Model:
Rendering is tile-based and highly parallel. Each tile may depend on
multiple input source blocks, and a tile cannot be rendered until all of
its required inputs have been loaded. Because tiles are independent once
their inputs are ready, they may be rendered and written in any order.

When a job begins, the Orchestrator publishes the active job context and
rendering parameters into shared memory, including the current ``job_id``.
Every queue packet carries both an operation code and a ``job_id``. The
``job_id`` increases monotonically for the lifetime of the daemon.

On every queue read, each process validates that the packet ``job_id``
matches the active ``job_id`` stored in shared memory. Packets for older or
invalid jobs are discarded immediately.

- Only one job is active at a time.
- A job may contain thousands of tiles.
- Tiles may be rendered and written out of order.
- Input blocks are coordinated through queue messages, while bulk tile data
  and job context live in shared memory.
- ``job_id`` validation is the primary safeguard against stale packets from
  earlier jobs.
- rendering is entirely controlled by  yml settings.
- the rendering system has four  major engines with feature libraries: factor_engine, compositing_engine, noise_engine, surface_engine
- for example, the compositing engine launches actions from the library: create_buffer, lerp,
  multiply, alpha_over, apply_zonal_gradient, output_buffer




