
# LandWeaverServer Overview

**LandWeaver** is a geospatial compositing system for turning raw GIS rasters into refined cartographic 
renders. The LandWeaver system consists of LandWeaverServer, the rendering backend, and LandWeaver, the companion 
configuration and preview client.

**LandWeaverServer** is the back-end rendering server that provides a structured way to 
combine multiple spatial layers, derive environmental control signals, and build reproducible rendering 
logic using text-based configuration rather than one-off manual styling. It supports both continuous rasters 
such as elevation, precipitation, canopy, and lithology, and categorical sources such as themed landcover layers. 

**LandWeaverServer** works with a companion project, **LandWeaver**, which provides a user-friendly interface for configuring and 
visualizing the rendering process.

![Sample LandWeaver render](https://github.com/corb555/LandWeaverServer/blob/6ace8f2d3b181e9f80a2c418ab9c9b67b1ee5af3/docs/images/grand%20canyon.png)

*Example output showing smooth biome transitions and naturalized categorical rendering from multiple GIS raster inputs.*

In this example, wetter North Rim conditions blend smoothly into more arid canyon terrain, while lithology-driven red rock areas 
remain visually coherent without blocky edges.

## LandWeaverServer Flow

```mermaid
flowchart LR
    Sources[Sources]
    Functions[Functions]
    Factors[Factors]
    Surfaces[Surfaces]
    BlendOps[Blend Ops]
    Output[Output]

    Sources --> Functions
    Functions --> Factors

    Sources --> Surfaces

    Factors --> BlendOps
    Surfaces --> BlendOps

    BlendOps --> Output
````

### Compositing Pipeline

**LandWeaverServer** is driven by a user-configured compositing sequence. 

* **Raster inputs** — ingest geospatial rasters such as DEM, precipitation, forest canopy, lithology, etc.
* **Logical blending** — combine layers using operations such as `blend_surfaces`, `alpha_over`, and `blend_buffers`
* **Controlled shading** — apply hillshade with highlight and shadow protection to preserve vibrancy 
and clean midtones

### Factor System

Factors are derived control rasters used as masks, blend weights, or effect strengths.
They commonly range from `0.0` to `1.0`.

* **Reusable control layers** — derive once, then use throughout the pipeline for blending, masking, and material placement
* **Apparent elevation logic** — displace or reshape environmental transitions to avoid rigid, artificial boundaries
* **Sensitivity-weighted shaping** — adjust scale, bias, contrast, and gamma-like sensitivity to control thresholds and softness


### Surface Synthesis

Surfaces are the visual materials of the map, synthesized as RGB output layers. 

* **Ramp based surfaces** — create surfaces from elevation color ramps  using  values such as elevation 
* **Hue perturbation and texture** — add controlled variation, grit, and tactile surface character
* **Geometry cleanup** — transform blocky categorical or coarse raster inputs into smoother visual forms
* **Naturalization** — inject procedural variation to create patchiness, clumping, and organic 
spatial texture

### Noise Library

**LandWeaverServer** includes a configurable multi-scale noise system for building organic texture. 

* **Weighted Gaussian scales** — combine fine and coarse structure in a controlled way
* **Anisotropic stretch** — create directional patterns for water, sediment, or wind-shaped surfaces

### Theme / Categorical Sources

**LandWeaverServer** supports both continuous rasters and discrete thematic rasters to create surfaces. For categorical sources, pixel 
values represent class IDs rather than continuous measurements, so they must be handled differently 
from elevation or precipitation. This is especially important when converting blocky classified rasters 
into smooth, visually coherent map surfaces. 

## Performance and Architecture

**LandWeaverServer** is built for both rapid iteration and large-scale production rendering. 

* **Multi-process rendering** — uses multiple processes to accelerate builds
* **Daemon-based architecture** — supports background execution and GIS-oriented caching rather than LRU
* **Windowed raster processing** — processes rasters a window at a time rather than reading entire datasets into memory
* **Fast preview workflow** — supports small previews for quick design iteration
* **Large-area builds** — scales to full regional renders with consistent output and reproducible pipelines
* **Client Communication** — uses a Unix domain sockets to communicate with clients for real-time updates and feedback

