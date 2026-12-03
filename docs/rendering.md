
# LandWeaver 

## Overview

LandWeaver is a GIS-based rendering system for turning georeferenced raster inputs into a 
polished map surface.

The system can use multiple GIS layers—such as elevation, 
slope, precipitation, forest cover, lithology, water proximity, and categorical land-cover rasters—in
a staged rendering workflow. This makes it possible to build complex outputs that look more like a finished 
terrain or landscape rendering than a simple raster.

Typical uses include:

- blending dry and humid terrain styles
- displaying categories from products such as USGS Landfire
- softening hard raster boundaries into more natural transitions
- applying hillshade, texture, and zonal effects

## High-level workflow

At a high level, a render works like this:

1.  **Sources**: The  input georeferenced rasters (DEM, Slope, Land Cover).
2.  **Factors**: A Factor is a normalized control layer, usually in the range `0.0` to `1.0`, that tells the renderer where and 
how strongly an effect should be applied. Factors are created by applying mathematical Functions to raw sources. For example, a Digital Elevation raster with values from `100m` to `4000m` can be transformed into a smooth `0–1` signal representing altitude.
3.  **Surfaces**: A surface is a render-ready visual layer, such as terrain color, vegetation color, snow, or rock overlay. It is created from a raster source, 
usually using a color ramp, theme styling, or texture modifiers.
4.  **Blend Operations**: These  operations combine Surfaces and Factors. For example, a `light_green_meadow` 
surface and a `dark_green_forest` surface are blended using a `tree_canopy` factor, where 1.0 draws the forest and 0.0 draws the meadow.
5.  **Pipeline**: The pipeline defines which of the above operations to run and their parameters.


```mermaid
flowchart LR
    Sources[Sources]
    Factors[Factors]
    Surfaces[Surfaces]
    BlendOps[Blend Ops]
    Output[Output]

    Sources --> Factors
    Sources --> Surfaces

    Factors --> BlendOps
    Surfaces --> BlendOps

    BlendOps --> Output
```

## Core rendering components

### Sources

**Sources** are the source georeferenced datasets used by the render.

These usually include georeferenced raster inputs such as:

* DEM
* slope
* precipitation
* forest canopy
* lithology
* categorical theme raster

---

### Surface

A **surface** is a render-ready visual layer.

A surface usually starts from one source raster and converts it into a color or material layer that can 
be blended into the render. It may  include modifiers such as mottling or texture.

A surface is not the source raster itself. It is the visual layer generated from that raster.

Examples:

* forest surface - a surface created from a color ramp file
* snow surface
* thematic overlay surface - a surface created from a category/theme file

---

### Factor

**Factors**  control where and how strongly a surface should appear. A factor is often a grayscale-like
signal in the range `0–1`, although some factors may carry raw physical values such as elevation in 
meters.

Typical factor roles include:

* blend mask
* opacity control
* transition zone
* distance gradient
* terrain constraint
* an individual theme category mask

Examples:

* moisture
* tree canopy
* snow mask
* elevation

A factor does not normally provide color by itself. Instead, it controls blending, masking, opacity, or 
other render actions.

---

### Function

A **function** is the logic used to create a factor.

Functions take source rasters and supporting data and turn them into usable render signals. For example, 
a function may:

* pass through an unmodified raster
* convert a continuous raster into a `0–1` mask
* create a categorical mask from a theme raster
* create a natural-looking snowline
* evaluate a custom mathematical expression

---

### Blend op

A **blend op** (blend operation) is a render step that combines layers typically using factors.

Blend ops define what to do with surfaces, factors, and buffers, such as:

* blend one surface into another
* multiply by a shading layer
* alpha-composite a thematic overlay
* write the final output

---

### Pipeline

The **pipeline** is the ordered list of rendering steps and their parameters.

This is the part of the config that says, step by step, how to build the final image. Each pipeline 
item usually references:

* a **blend op**
* one or more **surfaces**
* a controlling **factor**
* sometimes a target **buffer**

Because the pipeline is ordered, each step builds on the previous ones. 

---
## Additional  components

### Theme

A **theme** is a special raster in which each class is represented by a distinct pixel value.

For example, a theme raster might encode:

* glacier = 1
* volcanic = 2
* playa = 3

Any pixel with value `2` would be interpreted as volcanic.
The theme source must be an 8-bit Unsigned (uint8) categorical raster. Valid category IDs range from 1–255. The value 0 is reserved 
as NoData (Background), which the renderer will treat as fully transparent.

Themes are mainly used for category-based masking and overlays.

---

### Buffer

A **buffer** is an intermediate working image used during rendering.

Buffers store the results of blend steps so they can be reused later in the pipeline. The default buffer is  named `canvas`. 
Additional buffers can be created for more complex renders and later merged into the `canvas` buffer.


---

### Procedural Noise

The system includes a high-performance noise library used to transform rigid, "pixelated" GIS data into organic landscapes. 
Noise is pre-computed to ensure perfectly seamless tiling and instantaneous rendering updates when settings are changed.

Noise is applied in three distinct roles:

#### 1. Organic Wandering (The "Wiggle")
Noise can be used to "perturb" a geographic boundary so it doesn't follow a sterile elevation line.
*   **Where to find it:** In the **Factors** section settings.
*   **How it works:** By adjusting the `Jitter` and `Noise ID` settings, the noise  pushes the boundary (like a snowline 
or treeline) up or down.
*   **The Result:** Snow will "dip" into cold valleys and "recede" on sun-exposed ridges naturally, mimicking local micro-climates.

#### 2. Clumping & Transparency (The "Patchiness")
Noise can modulate the density of a layer to create varied, non-uniform distributions.
*   **Where to find it:** In the **Theme** or **Factors** section under `Noise Amplitude`.
*   **How it works:** The noise acts as a visibility mask. At high amplitude, it creates "holes" or gaps in the layer.
*   **The Result:** A forest canopy will look like a collection of individual tree clumps rather than a solid green block; sand 
areas will look "wispy" and thin at the edges.

#### 3. Surface Grit (Mottling)
Noise can be injected directly into the color of a surface to add tactile "tooth" and geological variety.
*   **Where to find it:** In the **Surface Modifiers** section, which is then assigned to a **Surface**.
*   **How it works:** The noise field "shifts" the RGB values of a color ramp slightly.
*   **The Result:** Large areas of flat color are broken up with "mottle," simulating mineral staining, soil variety, or rock grit 
without changing the underlying geographic data.

---

### Noise Profiles
Profiles are defined in the **Noise** section. Each profile is built from multiple **Sigmas** (spatial scales) which control 
the "frequency" of the noise:

*   **Large Sigmas (e.g., 200):** Create broad, sweeping organic masses. Use these for wandering boundaries that span miles.
*   **Small Sigmas (e.g., 2):** Create fine-grained "grit" or "fuzz." Use these for adding tactile detail to rock or soil.
*   **Anisotropic Stretch:** Settings that allow you to stretch noise in a specific direction (e.g., 4:1). This is used to 
simulate patterns like flowing water, wind-swept sand, or sedimentary rock layers.

---

### Noise Use
| Section               | How Noise is Used           | Purpose                              |
|:----------------------|:----------------------------|:-------------------------------------|
| **Factors**           | Jitter / Apparent Elevation | Makes boundaries wander naturally.   |
| **Themes**            | Noise Amplitude             | Creates clumping and wispy edges.    |
| **Surface Modifiers** | Mottling Intensity          | Adds color variety and surface grit. |

# DETAILS


## Surface Ops 

| Surface Op   | Purpose                                                                                                              | Typical use |
|-------------------|----------------------------------------------------------------------------------------------------------------------|---|
| `ramp`            | Uses a continuous raster value, most often elevation, to sample a color ramp and create a render-ready visual layer. | Elevation-based terrain coloring, snow coloring by elevation, broad terrain base layers |
| `theme`           | Uses a categorical theme raster and its class styling to create a visual overlay.                                    | Water, glacier, rock, volcanic, or playa overlays from a theme raster |

## Factor Ops

| Factor Op        | Purpose                                                                          | Typical  use                                                                    |
|-----------------------|----------------------------------------------------------------------------------|------------------------------------------------------------------------------------|
| `raw_source`          | Passes a source raster through unchanged                                         | Raw elevation in meters, raw slope, raw theme IDs.                                 |
| `mapped_signal`       | Translates a specific range of raw input values into the 0.0–1.0  range          | Moisture gradients, vegetation density, lithology influence, normalized elevation. |
| `theme_composite`     | Combines multiple thematic classes into one composite alpha mask.                | Water + rock + glacier overlays from a category raster.                            |
| `protected_shaping`   | Converts a grayscale raster into a safer brightness-modulation                   | Hillshade or texture modulation without crushing map colors.                       |
|                       | factor that protects shadows and highlights.                                     |                                                                                    |
| `specular_highlights` | Creates small bright glints from noise, optionally limited by a mask.            | Sparkle on water, glacier, or wet surfaces.                                        |
| `noise_overlay`       | Creates a texture-like multiply factor from a noise profile.                     | Surface mottling, mineral texture, canopy variation, water variation.              |
| `proximity_power`     | Converts a proximity or distance raster into a smooth distance-based gradient.   | Bathymetric darkening, shoreline fades, interior distance effects.                 |
| `categorical_mask`    | Creates a binary mask for one named category in a thematic raster.               | Water mask, glacier mask, volcanic mask, playa mask.                               |
| `edge_fade`           | Creates a soft transition within a named category using proximity.               | Shoreline fade, tree-line thinning, marsh or playa margins.                        |
| `constrained_signal`  | Builds a natural-looking boundary using a primary signal,                        | Snowlines, tree-lines, alpine bands, terrain-limited vegetation zones.             |
|                       | optional noise jitter, and a physical constraint.                                |                                                                                    |
| `raster_calculator`   | Evaluates a validated custom math expression using declared sources and factors. | Custom raster logic, one-off masks, terrain rules, prototype factors.              |

## Blend Ops 

| Operation                 | Purpose                                                              | Typical use                                        |
|---------------------------|----------------------------------------------------------------------|----------------------------------------------------|
| `create_buffer`           | Create or initialize a working buffer from a surface or solid color. | Start the canvas or create a diagnostic background |
| `blend_surfaces`           | Blend two surfaces using a factor.                                   | Transition between two terrain styles              |
| `blend_surface_to_buffer`  | Blend one surface into an existing buffer using a factor.            | Add vegetation, snow, or a local treatment         |
| `blend_buffers`            | Blend one buffer into another using a factor.                        | Merge two intermediate render results              |
| `multiply_op`             | Multiply a buffer by a modulation layer.                             | Hillshade, texture, darkening                      |
| `alpha_over_op`           | Overlay one layer on top of another with transparency.               | Thematic overlays such as water, rock, glacier     |
| `add_specular_highlights` | Add bright reflective glints.                                        | Water sparkle, wet highlights, icy shimmer         |
| `apply_zonal_gradient`    | Apply internal color variation within a zone.                        | Lake depth effect, shoreline fade, wetland tinting |

## Factors

**Factors** convert source rasters and supporting data into reusable **render signals**.

A **factor** is usually a 2D numeric layer used to control color blending, masking, opacity, shading, texture, or 
category-based effects. A factor is not usually the final image by itself. Instead, it acts like a control surface that tells
the rendering pipeline **where** and **how strongly** to apply an effect.

Some factors preserve raw values exactly, while others convert a raster into a normalized 0–1 mask, a distance-based gradient, 
a thematic class mask, or a more natural-looking terrain boundary.

## Factor Ops 

## raw_source
Prepares a source raster without change for pipeline use.  You cannot directly use a source raster without going through at
at least one factor.

## mapped_signal

`mapped_signal` converts one raster source into a normalized 2D influence signal and can optionally refine that signal with blur, noise modulation, contrast shaping, strength scaling, and zero preservation.

It is intended for continuous raster inputs such as precipitation, canopy, elevation-derived metrics, probability surfaces, density surfaces, or other numeric data that should become a normalized **0–1 factor signal**.

At a high level:

```text
source raster
    ↓
select one band
    ↓
map zero_at → 0 and full_at → 1
    ↓
optional refine_signal()
    ├─ blur
    ├─ noise modulation
    ├─ contrast
    ├─ preserve-zero gate
    └─ strength
    ↓
apply source validity mask
    ↓
final mapped signal
```

---

## Basic Example

```yaml
factors:
  precipitation:
    op: mapped_signal
    sources: [precipitation]

    zero_at: 100
    full_at: 1200
```

Conceptually:

```text
source value <= zero_at  → 0.0
source value >= full_at  → 1.0
values between them      → linearly mapped between 0 and 1
```

For example, with:

```yaml
zero_at: 100
full_at: 1100
```

a source value near `600` would produce a signal near `0.5`.

The exact endpoint behavior is implemented by `normalize_step()`.

---

# Source Contract

`mapped_signal` uses the **first configured source**:

```python
source_key = next(iter(lib_ctx.spec.sources))
```

A mapped signal therefore operates on one raster source.

Example:

```yaml
sources: [annual_precipitation]
```

If the source is unavailable, rendering fails with a `JobError`.

---

# Input Shape

The source may be either:

```text
2D: (height, width)
```

or:

```text
3D: (height, width, bands)
```

A 3D source requires selecting exactly one band.

After band selection, the operation requires a strict 2D plane.

Any other shape is treated as an upstream contract violation.

---

# Required Parameters

## `zero_at`

**Required:** yes  
**Type:** numeric  
**Default:** none  
**Minimum:** no explicit minimum enforced  
**Maximum:** no explicit maximum enforced

Defines the source value that maps to the bottom of the normalized signal.

Conceptually:

```text
zero_at → 0.0
```

Example:

```yaml
zero_at: 200
```

Values near or below `200` become little or no signal.

### Choosing `zero_at`

Choose the source value where the phenomenon should begin having meaningful influence.

Examples:

```text
precipitation:
    zero_at = arid baseline

tree canopy:
    zero_at = effectively treeless

slope:
    zero_at = flat terrain threshold
```

`zero_at` is expressed in the **native units of the source raster**.

---

## `full_at`

**Required:** yes  
**Type:** numeric  
**Default:** none  
**Minimum:** no explicit minimum enforced  
**Maximum:** no explicit maximum enforced

Defines the source value that maps to full normalized signal.

Conceptually:

```text
full_at → 1.0
```

Example:

```yaml
full_at: 1200
```

Values near or above `1200` become full signal.

### Choosing `full_at`

Choose the source value beyond which additional source intensity should no longer meaningfully increase the factor.

The range:

```text
zero_at → full_at
```

controls the sensitivity of the mapped signal.

A narrow range produces a rapid transition.

A broad range produces a gradual transition.

### Important

The code shown does not itself enforce:

```text
full_at > zero_at
```

or reject equal values. Those semantics depend on `normalize_step()`.

For normal monotonic mapping, configure `full_at` greater than `zero_at`.

---

# Band Selection

## `band`

**Required:** no  
**Type:** integer  
**Default:** `1`  
**Minimum:** `1`  
**Maximum:** number of bands in the source raster

Selects one band when the source raster is multi-band.

Example:

```yaml
band: 2
```

Band numbering is **1-based**, matching normal GIS/GDAL conventions.

Internally:

```text
band 1 → array index 0
band 2 → array index 1
...
```

If the requested band is less than 1 or greater than the source band's count, rendering fails.

For an already-2D source, `band` is ignored.

---

# Refinement

Refinement is globally controlled by:

```yaml
refine_signal: true
```

in the render configuration.

When it is disabled, `mapped_signal` performs only:

```text
band selection
→ normalization
→ validity-mask gating
```

When enabled, the normalized signal is passed through `refine_signal()`.

The refinement stack executes in this order:

```text
1. clip to 0–1
2. blur
3. noise modulation
4. contrast
5. preserve-zero gate
6. strength
7. final clip to 0–1
```

The order matters. Each stage operates on the result of the previous stage.

---

# Refinement Parameters

## `blur_px`

**Required:** no  
**Type:** float  
**Default:** `0.0`  
**Minimum effective value:** `0.0`  
**Maximum:** no explicit maximum enforced  
**Units:** pixels

Applies Gaussian-style smoothing to the normalized signal.

```yaml
blur_px: 3.0
```

A value of:

```text
0.0
```

disables blur.

Larger values create broader and softer transitions.

Typical conceptual behavior:

```text
0       no smoothing
1–3     small local softening
4–10    broad transition
10+     very broad regional smoothing
```

Those ranges are usage guidance, not validation limits.

### Effect

Blur can spread non-zero influence outside the original non-zero source region.

If that is undesirable, use:

```yaml
preserve_zero: true
```

See **Preserve Zero** below.

---

## `noise_strength`

**Required:** no  
**Type:** float  
**Default:** `0.0`  
**Minimum effective value:** `0.0`  
**Maximum:** no explicit maximum enforced  
**Recommended range:** `0.0–1.0`

Controls how strongly the selected noise field reduces the signal.

Noise is applied only when:

```text
noise_strength > 0
```

and:

```text
noise_id != "none"
```

The implementation does **not** add noise above the current signal.

Instead it varies the signal between:

```text
signal × (1 - effective_noise_strength)
```

and:

```text
signal
```

Therefore noise modulation primarily creates downward variation.

Example:

```yaml
noise_strength: 0.3
noise_id: forest
```

With a full signal of `1.0`, an effective strength of `0.3` allows the noise field to vary the result approximately between:

```text
0.7 and 1.0
```

before later refinement stages.

### Range Notes

No explicit upper bound is enforced in the shown code.

Values above `1.0` can push the calculated lower bound below zero before later clipping, so `0–1` is the natural operating range unless a deliberately extreme effect is desired.

---

## `noise_id`

**Required:** no  
**Type:** string  
**Default:** `"none"`

Identifies the noise provider used for modulation.

Example:

```yaml
noise_id: forest
```

Noise is disabled when:

```yaml
noise_id: none
```

or when:

```yaml
noise_strength: 0
```

The named provider is retrieved from:

```python
ctx.noises
```

and must return a 2D noise plane for the current rendering window.

The expected practical noise range is normally:

```text
0.0–1.0
```

because the noise value is used directly as an interpolation fraction.

The code shown does not explicitly clip the noise provider's result before use, so noise providers should honor their expected normalized contract.

---

## `noise_atten_power`

**Required:** no  
**Type:** float  
**Default:** `0.0`  
**Minimum:** no explicit minimum enforced  
**Maximum:** no explicit maximum enforced  
**Recommended:** `>= 0`

Controls how noise strength changes as the underlying signal becomes weaker.

The effective noise strength is:

```text
noise_strength × signal ^ noise_atten_power
```

### `0.0`

```yaml
noise_atten_power: 0.0
```

produces approximately constant noise strength anywhere the calculation is active:

```text
signal^0 = 1
```

so:

```text
effective strength ≈ noise_strength
```

### Positive values

```yaml
noise_atten_power: 1.0
```

causes noise to weaken with the signal.

For example:

```text
signal = 1.0 → 100% configured noise strength
signal = 0.5 → 50%
signal = 0.1 → 10%
```

With:

```yaml
noise_atten_power: 2.0
```

attenuation is stronger:

```text
signal = 0.5 → 25%
signal = 0.1 → 1%
```

This is useful when a factor has soft or vignetted edges and the edge should remain smooth rather than becoming noisy.

### Negative values

The code does not explicitly reject negative values, but they are generally undesirable because:

```text
signal ^ negative_power
```

grows rapidly near zero and can become numerically problematic.

Use non-negative values.

---

## `contrast`

**Required:** no  
**Type:** float  
**Default:** `1.0`  
**Minimum:** no explicit minimum enforced  
**Maximum:** no explicit maximum enforced  
**Natural operating range:** `>= 0`

Adjusts the signal around the midpoint `0.5`.

Formula:

```text
(signal - 0.5) × contrast + 0.5
```

followed by clipping to:

```text
0.0–1.0
```

### `contrast: 1.0`

No change.

### Greater than `1.0`

Increases separation around the midpoint.

```yaml
contrast: 1.5
```

pushes low values lower and high values higher.

This makes transitions more decisive.

### Between `0` and `1`

Compresses values toward `0.5`.

```yaml
contrast: 0.7
```

reduces contrast and makes the signal more moderate.

### `contrast: 0`

Collapses the signal to:

```text
0.5
```

before strength and optional preserve-zero behavior.

### Negative values

Not explicitly prohibited, but they invert the relationship around `0.5` and are unlikely to represent normal signal refinement.

---

## `strength`

**Required:** no  
**Type:** float  
**Default:** `1.0`  
**Minimum:** no explicit minimum enforced  
**Maximum:** no explicit maximum enforced  
**Recommended range:** `0.0–1.0`

Applies final global scaling:

```text
signal × strength
```

and then clips the result to:

```text
0.0–1.0
```

### Examples

```yaml
strength: 1.0
```

keeps the full refined range.

```yaml
strength: 0.7
```

limits a full signal to approximately:

```text
0.7
```

```yaml
strength: 0.0
```

produces zero everywhere.

Values above `1.0` are accepted by the shown code, but the final result is clipped to `1.0`, so they simply saturate high values sooner.

Negative values ultimately clip to `0`.

For predictable behavior, use:

```text
0.0–1.0
```

---

## `preserve_zero`

**Required:** no  
**Type:** boolean  
**Default:** `false`

Prevents refinement from creating signal where the original normalized input was zero.

When enabled:

```python
signal = signal * original_mask
```

after blur, noise, and contrast.

Example:

```yaml
preserve_zero: true
```

### Why this matters

Blur can spread influence across a hard zero boundary.

Suppose the normalized source is:

```text
0 0 0 1 1 1
```

Blur may create something conceptually like:

```text
0.00 0.05 0.25 0.75 0.95 1.00
```

With `preserve_zero: true`, pixels that were originally exactly zero are gated back to zero.

This is useful when zero has a strong semantic meaning such as:

```text
no canopy
outside modeled phenomenon
unsupported source region
no geological influence
```

### Important behavior

`preserve_zero` is not simply a binary mask.

The original normalized signal is multiplied back into the refined result. Therefore intermediate original values also attenuate the refined signal.

For example, an original normalized value of:

```text
0.25
```

will multiply the refined signal by `0.25`.

That makes this a strong preservation gate, not merely a "restore exact zero pixels" operation.

---

# Validity Mask and `default_fill`

After normalization and optional refinement, `mapped_signal` applies the source validity mask.

The source mask is retrieved from:

```python
masks_2d[source_key]
```

and must be 2D.

The final operation is:

```python
result = lerp(default_fill, refined_signal, valid_mask)
```

Conceptually:

```text
valid_mask = 1 → refined signal
valid_mask = 0 → default_fill
values between → interpolation
```

This allows validity masks to behave as either hard masks or soft gates.

---

## `default_fill`

**Required:** no  
**Type:** float  
**Default:** `0.0`  
**Minimum:** no explicit minimum enforced  
**Maximum:** no explicit maximum enforced  
**Recommended range for normalized signals:** `0.0–1.0`

Defines the output value used where the source is invalid or masked out.

Default:

```yaml
default_fill: 0.0
```

means invalid source pixels contribute no signal.

Other values can establish a baseline.

Example:

```yaml
default_fill: 0.2
```

means fully masked pixels receive a signal of `0.2`.

### Important

Unlike `refine_signal()`, the result of the final `lerp()` is not clipped again in the shown implementation.

Therefore values outside:

```text
0.0–1.0
```

can produce output outside the normal signal range.

For normal factors, keep `default_fill` within `0–1`.

---

# Parameter Summary

| Parameter | Required | Default | Practical / Enforced Range | Purpose |
|---|---:|---:|---|---|
| `zero_at` | yes | — | No explicit min/max | Source value mapped to signal `0` |
| `full_at` | yes | — | No explicit min/max | Source value mapped to signal `1` |
| `band` | no | `1` | `1..source_band_count` enforced | Select source band |
| `blur_px` | no | `0.0` | Effective `>= 0`; no upper bound | Smooth signal in pixel space |
| `noise_strength` | no | `0.0` | Recommended `0..1`; no explicit upper bound | Amount of downward noise modulation |
| `noise_id` | no | `"none"` | Registered noise ID | Noise provider |
| `noise_atten_power` | no | `0.0` | Recommended `>= 0` | Reduce noise near weak signal edges |
| `contrast` | no | `1.0` | Usually `>= 0`; no explicit upper bound | Shape signal around `0.5` |
| `strength` | no | `1.0` | Recommended `0..1`; final result clipped | Scale final refined signal |
| `preserve_zero` | no | `false` | boolean | Reapply original normalized signal as gate |
| `default_fill` | no | `0.0` | Recommended `0..1` | Value outside source validity mask |

---

# Execution Order in Detail

## 1. Fetch Source

The source named by the first `sources` entry is loaded.

Failure to find it aborts rendering.

## 2. Select Band

If the raster is multi-band, the selected band is extracted.

The result must be strictly 2D:

```text
(H, W)
```

## 3. Normalize

The source is mapped with:

```python
normalize_step(raw_plane, zero_at, full_at)
```

to create the base influence signal.

## 4. Refine Signal

Only when global:

```yaml
refine_signal: true
```

is enabled.

The refinement stack is:

```text
clip
→ blur
→ noise
→ contrast
→ preserve_zero
→ strength
→ clip
```

## 5. Apply Source Validity

The source validity mask determines how much of the refined signal is used:

```text
default_fill ←→ refined_signal
```

using linear interpolation.

---

# Example: Precipitation Signal

```yaml
factors:
  humid:
    op: mapped_signal
    sources: [precipitation]

    zero_at: 150
    full_at: 1400

    blur_px: 3.0
    noise_id: fine_mottle
    noise_strength: 0.15
    noise_atten_power: 1.0

    contrast: 1.1
    strength: 1.0
    preserve_zero: false
    default_fill: 0.0
```

Interpretation:

```text
150 mm or less       → approximately 0
1400 mm or more      → approximately 1
between              → continuous linear signal
blur                 → softens regional transitions
noise                → introduces small natural variation
noise attenuation    → keeps weak edges smooth
contrast             → slightly strengthens wet/dry separation
strength             → retains full factor amplitude
invalid pixels       → 0
```

---

# Example: Canopy Signal With Zero Preservation

```yaml
factors:
  forest:
    op: mapped_signal
    sources: [tree_canopy]

    zero_at: 5
    full_at: 80

    blur_px: 2.0
    noise_id: forest
    noise_strength: 0.25
    noise_atten_power: 1.5

    contrast: 1.0
    strength: 0.9
    preserve_zero: true
```

Here, blur and noise can shape the supported canopy signal, but `preserve_zero` strongly suppresses influence where the original normalized canopy signal was zero.

---

# Design Notes

## `mapped_signal` is normalization, not classification

It does not divide the source into categories.

Instead it converts numeric source magnitude into a continuous influence field:

```text
0.0 ←────────────→ 1.0
```

This makes it appropriate for interpolation, blending, factor weighting, and other continuous rendering operations.

## Source units remain external

`mapped_signal` has no knowledge of source units such as:

```text
millimeters
meters
percent canopy
degrees
population
probability
```

`zero_at` and `full_at` are interpreted in whatever units the source raster already uses.

## Refinement is intentionally generic

Blur, noise, contrast, and strength operate only on the normalized signal.

They do not understand the semantic meaning of the source.

That allows the same mechanism to be used for very different environmental and cartographic factors.

---

# Recommended Configuration Strategy

Start with only:

```yaml
zero_at:
full_at:
```

and inspect the resulting signal.

Then add refinement one feature at a time:

```text
1. zero_at / full_at
2. blur_px
3. noise_id + noise_strength
4. noise_atten_power
5. contrast
6. strength
7. preserve_zero if needed
```

This makes it much easier to understand which operation is producing a visual change.

For most factors, the two most important parameters remain:

```text
zero_at
full_at
```

Everything else shapes the signal produced by that fundamental mapping.
## theme_composite

Builds one combined **alpha mask** from one or more thematic categories in a categorical raster.

This is used when you have a theme or classification raster and want selected classes—such as water, rock, glacier, 
volcanic, or playa—to contribute to a single overlay mask. The function evaluates the 
active category settings and merges them into one composite transparency layer. 

### What it is good for

Use `theme_composite` when you want to overlay one or more thematic classes on top of the main terrain rendering. You
can also optionally smooth edges or apply other effects.  This has to be done within a theme because it has to handle
overlapping edges between thematic classes caused by the effects.

Typical uses include:

- Extracting and drawing water, rock, and glacier classes from a category raster over a base terrain
- softening the edges of class boundaries so they do not look pixelated
- applying one combined overlay even when several categories are active

### Examples

### Sample

```yaml
theme_factors:  
      water:
        enabled: true
        blur_px: 3.0
        noise_amp: 0.2
        contrast: 1.0
        max_opacity: 1.0
        noise_id: fine_mottle
        max_rgb_shift: 10.0
        rgb_shift_vector: [0.3, 0.3, 0.4]
        shift_noise_id: forest

      rock:
        enabled: true
        blur_px: 2.0
        noise_amp: 0.3
        contrast: 0.8
        max_opacity: 1.0
        noise_id: forest
        shift_noise_id: fine_mottle      
        max_rgb_shift: 10.0        
        rgb_shift_vector: [1.0, 0.4, 0.2] 

```

### When to use it

Use `theme_composite` when you want a **smoothed, combined overlay mask** from a thematic raster.

Use `categorical_mask` when you only need **one named class** as a simple binary mask.

## `protected_shaping`

Turns a grayscale signal into a **safe multiplicative shaping factor** for shading and texturing.

It is intended for inputs such as hillshade, terrain lighting, or texture rasters where higher values represent stronger signal intensity. `protected_shaping` normalizes that signal, applies optional gamma and strength adjustment, and protects the darkest and brightest regions from becoming excessively destructive when multiplied into the rendered image.

In map terms, it lets you add relief, texture, and tonal variation while preserving the underlying palette and keeping important color differences readable.

### Input expectations

The source raster should represent a **positive intensity signal**, not a signed adjustment around a neutral midpoint.

For a typical 8-bit source with:

```yaml
input_scale: 255.0
```

LandWeaver interprets the source as:

* `0` — minimum signal intensity
* `255` — maximum signal intensity
* `128` — an intermediate intensity, **not a neutral value**

The source is normalized to `0.0–1.0` before shaping.

For illumination sources such as hillshade or terrain lighting:

* `255` means fully illuminated and produces no darkening before strength/protection adjustments.
* Lower values progressively darken the destination.
* `0` represents the deepest source shadow.

Source generators should produce the underlying grayscale signal only. They should **not** pre-apply LandWeaver gamma, strength, shadow protection, or highlight protection; those behaviors belong to `protected_shaping`.

### What it is good for

Use `protected_shaping` when you want to convert a grayscale source into controlled light/dark modulation.

Typical uses include:

* applying hillshade without crushing terrain colors into black;
* adding terrain lighting while preserving palette variation;
* adding texture or tonal variation without overwhelming the underlying image;
* preserving readable detail in deep shadows and bright highlights.

### How shaping works

After normalization, `protected_shaping` applies:

1. **Gamma** — adjusts the tonal distribution of the source signal.
2. **Shadow protection** — limits the influence of very dark source values.
3. **Highlight protection** — limits shaping near the brightest source values.
4. **Strength** — controls how far the resulting factor moves away from the neutral multiplicative value of `1.0`.

The resulting factor is intended for use with a compositing operation such as `multiply`.

### Examples

* Use an 8-bit hillshade where `255` represents full illumination to give terrain more depth without making valleys excessively dark.
* Use a terrain-lighting raster to emphasize geographic form while preserving the LandWeaver palette underneath.
* Use a grayscale texture raster to add surface variation without destroying bright snow, rock, water, or other strongly colored features.

### Sample

```yaml
factors:
  hillshade_safe:
    op: protected_shaping
    sources: [hillshade]
    params:
      input_scale: 255.0
      gamma: 1.25
      low_start: 0.0
      low_end: 0.2
      protect_lows: 0.02
      high_start: 0.85
      high_end: 1.0
      protect_highs: 0.02
      strength: 0.85
```

### When to use it

Use `protected_shaping` when a grayscale raster will act as a **brightness modifier** and you want a more controlled, cartographic result than applying the raw signal directly.

Do not use it for sources that encode `128` or `0.5` as a neutral midpoint unless they are first converted to the positive intensity convention expected by this operation.


## specular_highlights

Creates bright glints or sparkle highlights from a noise pattern, optionally limited by a mask.

This is useful for adding small bright highlights to surfaces such as water, wet areas, ice, or reflective terrain. 
The effect is controlled by a noise profile and shaping parameters. 

### What it is good for

Use `specular_highlights` when you want localized sparkle rather than broad shading.

Typical uses include:

- sun glints on water
- ice sparkle on snow or glacier surfaces
- wet-looking highlights on dark surfaces

### Examples

- Add point-like highlights only inside lake polygons.
- Add subtle glints to glacier areas or wet playa surfaces.

### Sample

```yaml
factors:
  water_glints:
    op: specular_highlights
    noise_id: water
    required_factors: [water_mask]
    params:
      scale: 6.0
      floor: 0.4
      sensitivity: 2.0
```

### When to use it

Use `specular_highlights` when you want **small bright reflections**.

Use `noise_overlay` when you want **broad texture modulation** instead.


## noise_overlay

Creates a multiply-ready texture factor from a named noise profile, optionally limited by a mask.

This function produces controlled fine or medium-scale variation that can be used to break up flat areas, add 
mottling, or create a more natural-looking surface. The result is centered 
around **1.0**, which makes it suitable for multiply-style blend. 

### What it is good for

Use `noise_overlay` when you want a surface to feel less flat and more organic.

Typical uses include:

- subtle color or brightness variation in water
- granular mineral texture on rock
- surface mottling in vegetation, desert soils, or snow

### Examples

- Add broad, stretched texture to lakes or coastal water.
- Add fine mineral variation to a rock overlay.
- Add canopy-style texture to vegetation masks.

### Sample

```yaml
factors:
  rock_texture:
    op: noise_overlay
    noise_id: fine_mottle
    required_factors: [rock_mask]
    params:
      scale: 3.0
      intensity: 0.2
```

### When to use it

Use `noise_overlay` when you want **textural breakup** based on a noise profile.

Use `specular_highlights` when you want **isolated bright points** instead of overall texture.

## proximity_power

Converts a proximity raster into a **distance-based gradient**, optionally limited by a mask.

This is useful when you already have a distance or proximity raster and want to convert it into a smooth fade from 
the edge or from the center of a feature. The 
result can be used for darkening, tinting, soft transitions, or zonal effects. 

### What it is good for

Use `proximity_power` when you want to create a gradient based on distance.

Typical uses include:

- bathymetric-style darkening in lakes
- shoreline transitions
- edge softening near certain features
- gradual interior effects inside a category

### Examples

- Darken water away from the shoreline using a water proximity raster.
- Build a smooth interior fade inside a wetland, playa, or glacier.

### Sample

```yaml
factors:
  water_depth:
    op: proximity_power
    sources: [water_proximity]
    required_factors: [water_mask]
    params:
      max_range_px: 300.0
      sensitivity: 2.5
```

### When to use it

Use `proximity_power` when your source raster already stores **distance from a feature** and you want to turn that 
into a smooth 0–1 gradient.


## categorical_mask

Creates a simple **binary mask** for one named category in a thematic raster.

If the target class is present, pixels in that class become `1.0`; all other pixels become `0.0`. This is 
the most direct way to isolate one category from a classification or theme raster. 

### What it is good for

Use `categorical_mask` when you want one named class as a clean yes/no mask.

Typical uses include:

- isolating water
- isolating glacier
- isolating rock
- isolating any named category from the theme registry

### Examples

- Create a water mask from a land-cover theme.
- Select only glacier pixels from a classified raster.
- Build a mask for volcanic, playa, or urban classes.

### Sample

```yaml
factors:
  water_mask:
    op: categorical_mask
    sources: [theme]
    params:
      label: water
```

### When to use it

Use `categorical_mask` when you need **one category only**.

Use `theme_composite` when you want **multiple thematic classes blended together**.


## edge_fade

Creates a smooth transition inside a named category using a proximity raster.

This is useful when you want a feature to fade gradually rather than having a hard binary edge. It is commonly used for 
shorelines, tree-lines, wetland edges, 
or any place where a categorical boundary should taper inward. 

### What it is good for

Use `edge_fade` when you want a named class to be strongest near one part of the feature and weaker near its edge or 
interior, depending on how the proximity raster was built.

Typical uses include:

- fading water toward the shore
- thinning vegetation at the tree-line
- creating a soft margin on thematic features

### Examples

- Create a smooth water alpha near shorelines.
- Thin a forest class near its edge instead of drawing a hard boundary.
- Build a gradual margin for playa, marsh, or glacier classes.

### Sample

```yaml
factors:
  shoreline_fade:
    op: edge_fade
    sources: [water_proximity]
    params:
      label: water
      ramp_width: 15.0
      sensitivity: 1.0
```

### When to use it

Use `edge_fade` when you want a **soft category edge** instead of a hard on/off mask.

### Note

This function assumes you already have a suitable proximity raster for the feature you want to fade.

## constrained_signal

Creates a natural-looking transition line or zone by combining:

- a primary geographic variable
- optional noise-based wandering
- a secondary physical constraint

This  is designed for boundaries that should not follow a perfectly smooth contour line. Instead, the boundary can wander 
naturally while still respecting terrain limits such as slope. 

### What it is good for

Use `constrained_signal` when you want a boundary that is:

- based on a measured variable such as elevation or distance
- softened into a transition zone
- made more natural with noise
- limited by a physical rule such as steepness

Typical uses include:

- snowlines
- tree-lines
- alpine vegetation limits
- moisture bands
- any terrain boundary that should wander naturally but still obey terrain conditions

### How it works

1. It starts with a **primary source** such as elevation.
2. It optionally adds **noise-based jitter** so the line does not follow a perfect contour.
3. It converts that result into a smooth **0–1 transition zone**.
4. It applies a **constraint source** such as slope to reduce or remove the signal where terrain conditions are unsuitable.

### Examples

- Snow appears above a certain elevation, but not on very steep cliffs.
- Tree-line wanders naturally upslope and downslope, but drops out on exposed rock faces.
- A moisture band follows a general elevation range but is constrained by another terrain variable.

### Sample

```yaml
factors:
  snow_mask:
    op: constrained_signal
    sources: [dem, slope]
    params:
      threshold: 3200
      ramp: 120
      noise_id: drifts
      jitter_amt: 300
      constraint_limit: 35
      constraint_fade: 8
```

### When to use it

Use `constrained_signal` when a boundary should feel **geographically believable** rather than mechanically uniform.

Use `mapped_signal` when you only need a straightforward continuous mask without this extra terrain logic.

## raster_calculator

The `raster_calculator`  allows you to write custom raster math directly using a restricted, validated math syntax. 
It is designed for advanced cases where you want a custom mask or influence surface without adding a new Python function. 

### What it is good for

Use `raster_calculator` when you want to combine existing sources and factors with custom logic such as:

- elevation-and-slope masks
- moisture and canopy combinations
- custom thresholding
- one-off terrain rules for preview testing

### Basic syntax

Set `op` to `raster_calculator` and provide an expression string in `params.expr`.

```yaml
factors:
  alpine_mask:
    op: raster_calculator
    sources: [dem]
    params:
      expr: "clamp((dem - 2500) / 500, 0, 1)"
```

### Variables

Expressions can use:

1. **Sources** listed in `sources: []`
2. **Factors** listed in `required_factors: []`

Any factor referenced here must be defined earlier in the configuration so it is available when the expression is evaluated.

```yaml
factors:
  moisture:
    op: mapped_signal
    sources: [precip]

  lush_valley:
    op: raster_calculator
    sources: [dem]
    required_factors: [moisture]
    params:
      expr: "moisture * (1.0 - clamp(dem / 1000, 0, 1))"
```

### Available functions

| Function                  | Description                               |
|---------------------------|-------------------------------------------|
| `clip(x, lo, hi)`         | Limit values to a range.                  |
| `min(a, b)` / `max(a, b)` | Cell-by-cell minimum or maximum.          |
| `pow(base, exp)`          | Power function.                           |
| `abs(x)`                  | Absolute value.                           |
| `sqrt(x)`                 | Square root.                              |
| `exp(x)` / `log(x)`       | Exponential and natural logarithm.        |
| `where(cond, a, b)`       | Conditional raster logic.                 |
| `blend(a, b, t)`           | Linear interpolation.                     |
| `clamp(x, lo, hi)`        | Readable alias for `clip`.                |
| `smoothstep(e0, e1, x)`   | Smooth 0–1 transition between two values. |

### NoData and dimensional safety

* Inputs are automatically converted to clean **2D raster arrays**
* valid-data masks are combined automatically
* if a referenced input has NoData at a pixel, the expression output is masked there too
* if the expression returns a single number, it is expanded to fill the full tile

### Sample

```yaml
factors:
  complex_snow:
    op: raster_calculator
    sources: [dem, slope]
    required_factors: [jitter]
    params:
      expr: "smoothstep(3000, 3200, dem + jitter) * (1.0 - smoothstep(35, 45, slope))"
```

### When to use it

Use `raster_calculator` when the built-in factors are close, but you need a **custom combination rule** for a 
specific render.

Use a dedicated built-in factor when the logic already exists, because built-in factors are usually easier to 
read and document.

## Blend Operations

### create_buffer

This starts the pipeline by placing a surface into a buffer.  Normally the pipeline uses the default buffer
named `canvas' although addtional buffers can be used for complex renderings.

In addition, rather than use a surface, you can create directly create a single colored surface and add it to the buffer.
```  - desc: Diagnostic Blackboard
    enabled: false
    blend_op: create_buffer
    buffer: canvas
    params:
      color: [0, 0, 0]  
 ```
### blend_surfaces

Blends two **surfaces** together using a **factor** as the control mask.

Use this when you have two different visual treatments and want the render to transition smoothly between them. 
A factor value near `0` favors the first surface, and a value near `1` favors the second.

Typical uses include:

- blending arid and humid terrain styles
- transitioning between two rock or soil palettes
- mixing lowland and alpine surface treatments

---

### blend_surface_to_buffer

Blends one **surface** into an existing **buffer** using a **factor** as the control mask.

Use this when you already have a working render in a buffer and want to add a new surface only where the factor allows it.

Typical uses include:

- adding vegetation to an existing terrain buffer
- applying snow to high elevations
- overlaying a special surface treatment in selected areas

---

### blend_buffers

Blends one **buffer** into another using a **factor** as the control mask.

Use this when two different intermediate render results have already been built and need to be merged.

Typical uses include:

- merging a humid-region render into a dry-region base
- combining two separately prepared terrain variants
- mixing alternate render branches back into the main canvas

---

### multiply_op

Multiplies a **buffer** by a factor or modulation layer to darken, shade, or texture the image.

Use this when you want to apply hillshade, tonal variation, or other multiplicative effects. Multiplication
usually makes the image darker unless the factor is near `1.0`.

Typical uses include:

- applying hillshade to terrain
- adding texture variation
- darkening selected regions based on a control factor

---

### alpha_over_op

Draws one visual layer over another using alpha blend.

Use this when you want an overlay to sit on top of the existing image, while respecting transparency. This is commonly 
used for thematic overlays and special feature layers.

Typical uses include:

- drawing water, rock, or glacier overlays
- placing a thematic surface over the terrain base
- adding feature layers that should sit visually above the background

---

### add_specular_highlights

Adds bright highlight glints to the current render.

Use this when you want small reflective highlights rather than broad shading. This is most useful for surfaces that 
should catch light, such as water, wet ground, or ice.

Typical uses include:

- water sparkle
- wet-looking highlights
- glints on glacier or snow surfaces

---

### apply_zonal_gradient

Applies a color gradient inside a specific zone, usually controlled by a factor and limited by a mask.

Use this when you want the color inside a feature to vary from edge to center or by distance. This is useful for 
depth-style effects or subtle internal variation.

Typical uses include:

- bathymetric-style darkening in lakes
- shoreline-to-center water gradients
- zonal tinting inside wetlands, playas, or snowfields

## Surfaces

Surfaces are created using `ops` as follows.

### Ramp Surface Op

A **ramp surface** uses a continuous raster value, most often elevation, to sample a color ramp and create a render-ready 
visual layer.

Use ramp surfaces when the appearance should vary smoothly across a continuous geographic variable.

Typical uses include:

- elevation-based terrain coloring
- snow color by elevation
- dry-to-moist land color variation
- broad terrain base layers

### Theme Surface Op

A **theme surface** uses a categorical theme raster and its class styling to create a visual overlay.

Use theme surfaces when the appearance depends on named classes rather than continuous values.

Typical uses include:

- land-cover or thematic category rendering such as USGS LANDFIRE
