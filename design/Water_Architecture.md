# LandWeaver Water Rendering —  Design

> Note: This describes one potential way to use LandWeaver to render water. LandWeaver is completely configuration driven
> and knows nothing about "water"

## 1. Overview

Water uses three primary geographical sources, and has two different output paths:

1. **LANDFIRE EVT** provides classified water in the categorical Theme raster. The river augmentation generated from HydroSHEDS 
is also burned into this raster. The adjusted EVT raster is the source consumed by final LandWeaver Theme rendering.
2. **OpenStreetMap (OSM)** supplies high-resolution lake, reservoir, and riverbank polygons. These feed shoreline slope 
estimation, synthetic bathymetry, and a standalone RGBA water raster.
3. **HydroSHEDS** supplies weighted stream centerlines, which are buffered to widths and burned into EVT. The centerline 
source does **not**  feed the high-resolution RGBA renderer. **This separation is intentional:** OSM river polygons 
already have their correct mapped widths; HydroSHEDS-derived widths are needed only for rivers represented as centerlines, 
where polygons are unavailable.

**Implementation boundary:** The high-resolution RGBA GeoTIFF is created, and LiteBuild declares 
`Hydro-Render -> Render-LandWeaver`,  and the current 
RGB-only surface/compositor does not yet consume it. This is **planned but not yet implemented**.

## 2. LiteBuild workflow

### 2.1 EVT / low-resolution categorical water

`Evt-Warp -> Evt-Reclassify -> Evt-PatchApply -> Evt-Align -> Evt-BurnRivers -> Evt-Smooth -> Evt-WaterReplace -> Render-LandWeaver`

`Evt-PatchRaster` feeds `Evt-PatchApply`. `Evt-BurnRivers` adds a river mask generated independently from HydroSHEDS.

`Evt-WaterReplace` is the profile-dependent category rewrite. The workflow report describes retaining category 4 for low-resolution profiles and replacing it with default for high-resolution profiles. **The Yellowstone configuration is erroneous**: `old-value: 4`, `new-value: 1`; the current Theme/QML maps 4 to `water`, **1 to `volcanic`**, and **6 to `default`**. This is a confirmed configuration typo that numeric category references failed to catch.

### 2.2 OSM polygons and synthetic depths

`Dem-Canonical -> Hydro-OsmAlign -> Hydro-WaterOsmExtract`;
`Hydro-WaterOsmExtract + Dem-Slope -> Hydro-ShoreSlopeCsv`;
`Hydro-WaterOsmExtract + Hydro-ShoreSlopeCsv + Dem-Canonical -> Hydro-DepthRaster -> Hydro-Render`.

Outputs for Yellowstone:

| Producer | Output | Representation |
|---|---|---|
| `Hydro-WaterOsmExtract` | `Yellowstone_water.gpkg` | OSM polygon features |
| `Hydro-ShoreSlopeCsv` | `Yellowstone_lake_slopes.csv` | Feature-ID-indexed exterior slope estimates |
| `Hydro-DepthRaster` | `Yellowstone_synthetic_depth.tif` | DEM-grid float32 depth; -9999 NoData on land |
| `Hydro-Render` | `Yellowstone_water_rgba.tif` | Four-band uint8 RGBA GeoTIFF |

Configured OSM includes `natural=water`, `waterway=riverbank`, and `landuse=reservoir`, minimum area 20,000 m², and exclusions for intermittent and seasonal tags. `osm_to_gpkg.py` delegates include/exclude selection to **Osmium `tags-filter`**: includes are a positive selection, and exclusions are applied with `--invert-match` against the selected PBF. The configured `a/seasonal!=no` expression merits a controlled extraction test for untagged features; this document does not infer its missing-tag matching behavior. The minimum-area filter uses equal-area measurement **after polygon assembly** and exempts polygons identified as rivers (`waterway=riverbank` or `water=river`).

### 2.3 HydroSHEDS river augmentation

`Hydro-RiversExtract -> Hydro-RiversWeight -> Hydro-RiversClip -> Hydro-RiversRasterize -> Evt-BurnRivers`.

* Source: `hydrosheds_v2_na_rivers.gpkg`, filtered by `ORD_STRAH >= 3`.
* Weight: `gpkg-calc --calc catchment_strahler`: `max(UPLAND_SKM ** 0.4, order_floor)`, where the order floor is 40 for Strahler ≥8, 25 for 7, 15 for 6, 8 for 5, 4 for 4, and 1 otherwise.
* Rasterizer: converts river weight into a **linear, clamped geographic width**, buffers each centerline by half-width, subtracts user-supplied polygon exclusion masks, and rasterizes to the DEM grid. Yellowstone uses **3–120 m** widths, `--all_touched`, and burn value **4**.
* `Evt-BurnRivers` overlays value 4 onto the aligned EVT Theme raster. Although the QML has a separate named `river` class (7), this path  makes rivers `water` (4).

## 3. Shoreline slope algorithm

`lakeshore_slope.py` first classifies each OSM polygon using the `water` tag and `waterway=riverbank`. Lake, pond, and reservoir are eligible for slope estimation; riverbanks are recorded with status `EXCLUDED_RIVER`.

Eligible shorelines are sampled at up to **48** perimeter positions by default, weighted by perimeter length. A normal offsets sampling roughly **two ground pixels landward** from the boundary (outside the water polygon). The slope source is a raster of **degrees**, not a DEM. Valid observations are transformed with `tan(deg2rad(angle))`, yielding a grade used downstream. Status, sample count, quality, and slope statistics are recorded in the feature-ID-keyed CSV. The depth generator falls back to a default slope of **0.02** if the slope sample is missing, invalid, or insufficient.

Important limitation: this estimates a **single representative exterior slope per lake**, not a spatially varying subaqueous slope field. Islands/holes are not used for the exterior sampling.

## 4. Synthetic bathymetry algorithm

`lake_synthetic_depth.py` processes each **whole water polygon**, even if the output DEM clips part of it, and writes a float32, DEM-aligned output.

For eligible lakes:

1. Convert the polygon to a solver grid of nominal **8 m** ground cells; enlarge cells as needed to limit the solver to **250,000 cells**.
2. Rasterize the polygon and solve the Poisson equation `-Laplacian(u) = 1`, with zero potential at the shoreline, by conjugate gradient.
3. Normalize the interior Poisson potential to `u / max(u)`.
4. Estimate maximum depth as `min(depth_cap, shoreline_grade × sqrt(area / π) × ground_m_per_map_unit × depth_scale)`. The default depth scale is **0.3**; Yellowstone's depth cap is **50 m**.
5. Apply either `roundness` shaping, `1 - (1-u)^roundness`, or the configured `plateau` shaping: `s = clip(u / plateau_ratio, 0, 1)` and `profile = 2s - s²`. Yellowstone uses `plateau_ratio=0.75`; the interior reaches a fully constant depth when `u >= 0.75`.
6. Multiply by maximum depth; bilinearly resample to canonical DEM pixels, masking outside the original polygon.

Polygons classified as rivers by the shoreline CSV receive **constant depth 5 m** (default); they are not solved as lake basins. Very small lakes may receive a flat-depth fallback. Overlapping polygons use max depth by default.

**Depth discontinuity investigation:** A plateau produces an intentionally broad constant-depth interior, and the nonlinear renderer further remaps depth values. The abrupt visual transition must be isolated between the bathymetry GeoTIFF and its rendered RGBA image before attributing it to either stage.

## 5. High-resolution RGBA renderer

`render_lake_depth.py` reads depth in windows and produces 4-band RGBA GeoTIFF. Valid depth pixels receive:

` t = clip(depth / deep_at, 0, 1) ** gamma `

` RGB = (1 - t) × rgb_0m + t × rgb_deep `

` alpha = (1 - t) × alpha_0m + t × alpha_deep `

Land/NoData receives alpha 0. Yellowstone configuration:

| Parameter | Value |
|---|---|
| `rgb-0m` | `#38444d` |
| `rgb-deep` | `#2e3940` |
| `deep-at` | 48 m |
| `gamma` | 2.0 |
| `alpha-0m` | 210 |
| `alpha-deep` | 255 |
| `edge-ramp-px` | 0 (disabled) |
| `river-depth` | 5 m |
| `river-width-px` | 1.2 |
| `river-alpha` | 190 |
| `river-rgb` | `#38444d` |

Shoreline edge feathering is available but is disabled in Yellowstone. River styling is a postprocess: any valid depth pixel **exactly equal to 5 m** is treated as a river; river coverage can be extended outward with an antialiased pixel-distance dilation, avoiding recoloring other valid water pixels. This classification by a numeric depth sentinel can accidentally include lake pixels that happen to equal 5 m. River widening here is **fixed pixels**, not scaled by HydroSHEDS river weight. That is appropriate as a *styling* parameter for polygon-derived rivers, not a substitute for polygon-defined geographic width. The HydroSHEDS weight-to-width conversion is reserved for centerline-derived rivers without mapped polygons.

## 6. Final LandWeaver rendering

`render.yml` uses manifest-based source resolution: each logical source is mapped to a LiteBuild producer, and source paths are obtained from the build manifest. Resource derivation only loads sources required by active factors/surfaces and special theme composition.

Current pipeline order relevant to water:

`Arid/humid terrain buffers -> Theme items (theme_overlay, alpha_over with theme_composite mask) -> Snow -> Hillshade -> Tone -> Output`.

Theme IDs/colors are loaded from `EVT_theme.qml`; `theme_factors` settings match **labels** to QML category IDs. The named `categorical_mask` factor also resolves labels through the Theme engine and fails on unknown labels. The Theme overlay creates RGB pixels; its `alpha_over` operation is **RGB interpolation using a separate scalar factor**, not RGBA source-over compositing.

The surface engine explicitly requires surfaces with shape `(height, width, 3)`; non-opaque alpha channels in color ramps are rejected with guidance to move opacity into factors. The current `render_task` computes factors, generates RGB surfaces, crops, then runs the RGB compositing pipeline. Consequently high-resolution water integration needs an explicit alpha-to-factor or equivalent supported compositing path **if performed inside LandWeaver**. A simpler preferred option, described below, is a separate LiteBuild post-processing step, which avoids modifying LandWeaver’s three-channel surface contract.

`manifest.sources`  has `theme: Evt-WaterReplace` and **does not declare `Hydro-Render`**. The LiteBuild DAG nonetheless lists `Hydro-Render` as a dependency of `Render-LandWeaver`.

## 7. Category registry and hard-coded IDs

Current QML and reclassify YAML agree on these numeric assignments:

| Name     | ID   |
|----------|-----:|
| void     |    0 |
| volcanic |    1 |
| rock     |    2 |
| playa    |    3 |
| water    |    4 |
| glacier  |    5 |
| default  |    6 |
| river    |    7 |
| alluvial |    8 |
| canyon   |    9 |
| badland  |   10 |

**Confirmed hard-coded category dependencies:**

* `Evt-WaterReplace` takes numeric `old-value`/`new-value` (4 and incorrect 1 in Yellowstone).
* `Hydro-RiversRasterize` burns numeric category **4** into the river mask; `Evt-BurnRivers` also explicitly uses numeric `--value 4`.

This identifies **at least three numeric references in two logical operations**, rather than assuming there are only two sites. Theme rendering itself largely uses named categories. `category_fill.py` and its CLI accept numeric `old_value` and `new_value`, validate raster dtype/range and NoData safety, and replace matching values blockwise—but do **not** validate category semantics. `overlay_layers.py`/CLI similarly accept numeric value filters and copy categorical pixels from aligned rasters or rasterized GeoPackages. `reclassify.py` encodes a named category-to-integer output LUT, but the downstream editing commands  do not resolve the names. The Yellowstone water→volcanic typo was therefore accepted because ID 1 is a legal integer. A full search of all workflow definitions is still desirable.

**Desired invariant (future change):** User-facing configuration selects category names; an authoritative registry resolves them to integer pixel values with strict validation. Numeric raster values remain valid internal storage.

## 8. Performance (Yellowstone run, November 6)

Total elapsed wall time **47:27.20**, reported effective parallelism **2.0×**. Selected water stage durations (sum is task time, not additive wall time):

| Stage | Time |
|---|---:|
| Hydro-OsmAlign | 4:25.22 |
| Hydro-WaterOsmExtract | 0:09.94 |
| Hydro-ShoreSlopeCsv | 0:05.90 |
| Hydro-DepthRaster | 0:44.97 |
| Hydro-Render | 0:20.31 |
| Hydro-RiversExtract | 4:46.91 |
| Hydro-RiversWeight | 3:02.43 |
| Hydro-RiversClip | 0:05.77 |
| Hydro-RiversRasterize | 0:04.07 |
| Evt-BurnRivers | 0:05.61 |
| Evt-WaterReplace | 0:03.71 |

The bathymetry-plus-RGBA stages together cost **65.28 s**, significantly less than full-area source preprocessing. Incremental LiteBuild execution can avoid repeating unaffected expensive stages.

## 9. Findings classified by status

### Confirmed current behavior

* Low-resolution water comes from EVT classification, optionally augmented by weighted HydroSHEDS rivers.
* High-resolution OSM polygons produce slope measurements, a synthetic depth GeoTIFF, and an RGBA GeoTIFF.
* Current rendering uses RGB Theme surfaces, factor masks, and normal terrain compositing.
* River styling in the RGBA raster is based on constant depth and fixed pixel dilation, not a weighted centerline width.

### Confirmed typo / defect

* The Yellowstone water replacement changes `water` (4) to `volcanic` (1), despite the described intent of replacing with `default` (6).
* Numeric Theme IDs are embedded in category operations and are susceptible to silent semantic mistakes.

### Planned, not implemented

* Compositing the OSM-derived high-resolution RGBA water raster into the final rendered image.

### Design issues / hypotheses requiring visual or test verification

* Depth plateau plus gamma mapping may be responsible for the apparent abrupt shallow/deep transition.
* Narrow OSM river polygons may become too faint at target display scale even with accurate mapped widths; evaluate antialiasing and screen-space visibility without altering their underlying geometry. HydroSHEDS widths apply only to river **vectors without polygons**; matching OSM polygons to HydroSHEDS centerlines is **not required** for existing polygon widths.
* Lake transparency should be evaluated against terrain shading and shoreline characteristics after high-resolution integration.
* Confirm missing-tag handling for the configured `a/seasonal!=no` Osmium expression with an extraction test.

## 10. Additional confirmed source behavior

* **OSM extraction:** `osm_to_gpkg.py` calls external Osmium to filter include/exclude tag expressions, then `ogr2ogr` to create/reproject/validate a water GeoPackage. It filters non-river polygons by ground area measured in an equal-area projection; identified river polygons are exempt. Yellowstone  uses **20,000 m² (2 ha)** as the standing-water threshold.
* **Categorical replacement:** `category_fill.py` replaces integer category IDs without access to class-name semantics. Matching a valid but wrong ID silently succeeds; this directly explains Yellowstone's accidental `water → volcanic` substitution.
* **Categorical overlays:** `overlay_layers.py` copies valid overlay pixels, optionally restricted by numeric values, onto a matching raster grid. This is categorical overlay, not alpha blending.
* **HydroSHEDS weights:** `gpkg_calc.py` combines upstream area and Strahler order using `max(UPLAND_SKM ** 0.4, Strahler-floor)`; `river_rasterize.py` converts that weight to geographic width for *centerline-only* rivers.

## 11. Proposed post-LandWeaver water integration (not implemented)

**Preferred design:** Keep hydrology generation and water styling outside the LandWeaver rendering engine. Introduce a small LiteBuild step, provisionally **`Hydro-Composite`**, after `Render-LandWeaver` and before `Export-StackRelief`:

```text
Render-LandWeaver (RGB terrain) ─┐
                                 ├─> Hydro-Composite (RGB) ─> Export-StackRelief ─> tiles/publish
Hydro-Render (RGBA water) ───────┘
```

The operation would check or establish identical CRS, transform, dimensions and pixel grid, then alpha-composite the pre-rendered RGBA water over the finished terrain RGB, window by window:

`output_rgb = (water_alpha / 255) * water_rgb + (1 - water_alpha / 255) * terrain_rgb`

The step should **only** composite. Water color, depth styling, opacity, ripples, and optional highlights remain the responsibility of `Hydro-Render`. This avoids changing LandWeaver's RGB-only surface, factor, worker, and compositing contracts. Rewire export to consume the new composite rather than the direct `Render-LandWeaver` output. Exact new step names and workflow wiring are provisional.

**Important rendering-order consequence:** As a postprocessing layer, water is unaffected by LandWeaver's subsequent snow, hillshade, and tone operations. That is likely desirable for a flat water surface, but shoreline integration must be checked visually.

## 12. Proposed visual improvements (not implemented)

### 12.1 Lake bathymetry and transparency

* Investigate the abrupt shallow-to-deep transition by comparing the depth raster with the RGBA output. The configured Poisson plateau profile (`plateau-ratio: 0.75`) and color gamma (`2.0`) should be tested separately before changing algorithms.
* Explore **depth-dependent transparency** so shallows reveal some underlying terrain and deeper areas become more opaque. Existing `alpha-0m`, `alpha-deep`, `deep-at`, `gamma`, and edge feathering provide a first experiment path.
* Improve water colors beyond Yellowstone's subtle gray-blue endpoints (`#38444d` versus `#2e3940`). A candidate palette has **earthy/brown or olive shallows**, **blue-green intermediate depths**, and **blue deeper water**, without presupposing final colors. The existing absolute-depth gradient already supports shallow versus deep coloring within and across lakes. Synthetic depth is not measured bathymetry, so it cannot independently establish actual lake depth.

### 12.2 Lake population / AOI clutter

* Yellowstone's `min-area-m2: 20000` retains standing-water polygons down to **2 hectares**, which may be too small for the intended AOI visualization.
* Test filters of approximately **50,000 / 100,000 / 200,000 m²** and compare against rendered results; do not preselect a universal threshold.
* Consider resolution-aware filtering based on **output pixel footprint**, and potentially preserving named/important lakes. River polygons must remain exempt from standing-water size filtering.

### 12.3 River rendering

* **OSM river polygons:** preserve mapped geographic width. Improve visibility of narrow rivers with style, antialiasing, alpha, and (only if justified) small screen-space dilation—not HydroSHEDS width estimation.
* **HydroSHEDS river centerlines:** use calculated weights to estimate geographic widths only where no OSM polygon represents the reach. This augmentation presently enters EVT, not high-resolution RGBA.
* Audit the current constant-5-m-depth sentinel used by `render_lake_depth.py` to identify rivers: coincidentally equal-depth lake pixels can be misclassified. A semantic river mask or feature-type raster could ultimately be safer, but that is a future design choice.

### 12.4 Optional water-surface texture

* **Waves/ripples:** experiment with subtle georeferenced, directionally stretched, multiscale noise that is tile-seamless and restrained at small map scales.
* **Sun glint:** investigate a directional, subdued highlight with light direction as a configurable input. This is more speculative than ripples and should not compromise cartographic readability.
* Keep both effects inside the water styling stage if adopted, not in the final alpha composite. Consider disabling or reducing texture at broad zooms.

## 13. Candidate implementation order (design discussion only)

1. Replace numeric Theme-category configuration references with **strict name-based resolution**. Fix Yellowstone `water → volcanic` to its intended `water → default` behavior. This is the highest-confidence correction.
2. Add the minimal post-LandWeaver alpha-composite step and validate shoreline alignment/output.
3. Review lake size filtering and trace the bathymetry discontinuity using depth versus RGBA comparisons.
4. Tune depth-related color/opacity for realistic shallow-to-deep transitions.
5. Address narrow rivers without changing OSM polygon widths; retain centerline-based HydroSHEDS width synthesis where needed.
6. Experiment with surface ripples and sunlight effects only after core integration is sound.
