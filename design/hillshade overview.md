# **LandWeaver — Terrain Shading Feature Specification**

*Draft 4 — End-to-end shadow control*

## **1. Objective**

Produce naturalistic terrain shading that conveys the shape, depth and scale of landforms while maintaining cartographic legibility.

The shading system must provide the ability to:

- Control the regional characteristics of cast and ambient shadows.
- Independently control the contribution of two shade sources.
- Control overall shadow intensity from minimal to intense.
- Establish a strict limit on maximum shading attenuation.
- Preserve terrain morphology, including fine surface detail and the distinction between open valleys and enclosed gullies.

## **2. Architecture**

The shading process consists of three independent stages, each with distinct responsibilities.

### **A. Data pipeline**

Region-aware · Terrain illumination generation

**Conventional hillshade**

Local terrain morphology

**Rayshader**

Cast and ambient illumination

**Shade 1**

**Shade 2**

### **B. Render factor — terrain_shading**

Region-independent · Shade mixing

S1 strength

S2 strength

Mix shade sources

Apply shadow strength

Enforce minimum brightness

**Shading factor [MIN, 1]**

### **C. Compositing operation — multiply**

Region-independent · Apply shading to RGB

Terrain RGB

Shading factor

Shaded terrain

## **3. Shading conventions**

All shade sources and shading factors use the same normalized illumination convention.

**Maximum darkness**\
**Neutral illumination**

| Value | Meaning                   |
| ----- | ------------------------- |
| 0.0   | Complete darkness         |
| 0.5   | Intermediate illumination |
| 1.0   | No shading                |

Strength parameters use the opposite convention: zero disables the effect, and increasing strength increases its contribution.

## **A. Data pipeline**

### **A.1 Purpose**

Generate terrain illumination rasters that describe the physical and morphological characteristics of the landscape.

The data pipeline is responsible for regional adaptation. Different landscapes may require different illumination characteristics to produce suitable inputs for LandWeaver Render.

### **A.2 Requirements**

- Generate conventional hillshade to represent local surface morphology.
- Generate cast shadows to represent directional illumination and terrain obstruction.
- Generate ambient shading to represent terrain enclosure.
- Within cast shadows, allow ambient shading to differentiate wide valleys from narrow gullies.
- Allow regional configuration of shadow intensity and ambient response.
- Produce spatially aligned shade rasters with a consistent illumination convention.

### **A.3 Existing configuration**

Example: Yosemite.

```
PARAMETERS:
  Rayshade-BlendShadows:
    ambient-floor: 0.3
    ambient-gamma: 1
    blend-mode: darken
    overwrite: true
    cast-internal-blur-px: 1.0
    shadow-strength: 0.5
```

| Parameter               | Responsibility                                                                      |
| ----------------------- | ----------------------------------------------------------------------------------- |
| `ambient-floor`         | Limit the ambient shadow contribution through tonal remapping.                      |
| `ambient-gamma`         | Control the relative illumination of open and enclosed terrain within cast shadows. |
| `blend-mode`            | Control mixing with an optional broad hillshade.                                    |
| `cast-internal-blur-px` | Smooth variations within cast-shadow regions.                                       |
| `shadow-strength`       | Control the overall strength of the ambient-modulated cast shadows.                 |

### **A.4 Regional adaptation**

Regional overrides are appropriate at this stage.

| Landscape    | Desired treatment                                               |
| ------------ | --------------------------------------------------------------- |
| Yosemite     | Reduce excessive shading associated with deep glacial valleys.  |
| Grand Canyon | Reduce excessive shading associated with extreme canyon relief. |
| Tetons       | Stronger shadows and pronounced ambient differentiation.        |

LandWeaver Render must not need to know which regional adjustments were made.

### **A.5 Outstanding design considerations**

The existing `ambient-floor` and `shadow-strength` parameters are mathematically redundant in `blend_cast_shadows`. Their effective combined strength is:

\\[ S\_{\text{effective}}=S(1-F) \\]

This is a potential simplification opportunity, but no data pipeline parameter changes are proposed at this stage.

## **B. Render factor —&#x20;**`terrain_shading`

### **B.1 Purpose**

Mix two shade sources into a single illumination factor with independent controls for source contribution, overall shadow intensity and maximum shading attenuation.

The operation must treat Shade 1 and Shade 2 generically. It must not assume that either source represents detail hillshade, broad hillshade, cast shadows or ambient shading.

### **B.2 Existing configuration**

```
hillshade:
  op: terrain_shading
  sources:
    - hillshade_detail
    - hillshade_broad
  params:
    s1_strength: 0.87
    s2_strength: 1
    shadow_strength: 1.9
    blend_mode: darken
    min_brightness: 0.31
```

### **B.3 Functional requirements**

| Parameter         | Desired behavior                                                                       |
| ----------------- | -------------------------------------------------------------------------------------- |
| `s1_strength`     | Independently control the contribution of Shade 1, from disabled to full contribution. |
| `s2_strength`     | Independently control the contribution of Shade 2, from disabled to full contribution. |
| `shadow_strength` | Control overall shadow intensity, from disabled to intense.                            |
| `min_brightness`  | Establish a strict lower bound on the output illumination factor.                      |

The need for an exposed `blend_mode` parameter remains to be determined.

### **B.4 Shade mixing**

The mixing operation must:

- Treat both sources equally.
- Respect their independently configured strengths.
- Preserve useful terrain information from both sources wherever practical.
- Avoid unnecessarily accumulating shadow darkness.
- Produce neutral illumination when neither source contributes shading.

The mathematical mixing methodology has not yet been selected.

The existing methods have known limitations:

| Method     | Benefit                             | Limitation                                |
| ---------- | ----------------------------------- | ----------------------------------------- |
| `darken`   | Avoids cumulative darkness          | Can suppress one shade source entirely    |
| `multiply` | Retains influence from both sources | Can produce excessive cumulative darkness |

### **B.5 Shadow strength**

Shadow strength controls the intensity of the mixed illumination signal.

Required behavior:

- Zero produces neutral illumination.
- Increasing strength increases or maintains darkness.
- Intense shading must be achievable without violating the minimum brightness limit.
- Changes to shadow strength must not change the configured relative source contributions.

The mathematical response curve and parameter range remain to be determined.

### **B.6 Minimum brightness**

Minimum brightness is a **hard lower bound**, not a tonal shift, compression or remapping operation.

The output factor must satisfy:

\\[ F\_{\text{output}}\in[\text{MIN},1] \\]

The protection is applied after shade mixing and shadow intensity adjustment:

```
result = np.maximum(shading, min_brightness)
```

**Minimum brightness**

## **0.40**

Unprotected illuminationDesired — hard minimumCurrent — tonal remapping (unwanted)

Maximum darknessNeutral

The hard minimum leaves every illumination value above the threshold unchanged.

The limit applies to the shading factor, not the final RGB brightness.

Values below the limit become identical. This is an intentional consequence of enforcing strict protection.

### **B.7 Architectural requirements**

- Region-independent processing.
- No knowledge of the underlying RGB terrain.
- No assumptions about the origins of either shade source.
- No automatic adjustment of user-selected parameters.
- No per-tile or image-wide statistical normalization.
- Consistent output for identical input values and configuration.
- Invalid source pixels contribute neutral illumination.

### **B.8 Behavioral guarantees**

| Condition                                         | Required result                               |
| ------------------------------------------------- | --------------------------------------------- |
| S1 strength = 0                                   | Only Shade 2 contributes                      |
| S2 strength = 0                                   | Only Shade 1 contributes                      |
| Both source strengths = 0                         | Neutral factor                                |
| Both shade inputs = 1                             | Neutral factor                                |
| Shadow strength = 0                               | Neutral factor                                |
| Minimum brightness = 0                            | Unrestricted shading                          |
| Minimum brightness = 1                            | Neutral factor                                |
| Minimum brightness increases                      | Only factors below the new limit are affected |
| Sources and corresponding strengths are exchanged | Identical result                              |

## **C. Compositing operation —&#x20;**`multiply`

### **C.1 Purpose**

Apply the shading factor produced by `terrain_shading` to the current RGB terrain buffer.

### **C.2  configuration**

```
- desc: Add hillshades
  name: Hillshade
  enabled: true
  op: multiply
  factor: hillshade
  buffer: canvas
  params:
    tint:
      - 213
      - 223
      - 230
```

### **C.3 Functional requirements**

The compositing operation multiplies each RGB channel by the corresponding spatial shading factor.

\\[ RGB\_{\text{output}}=RGB\_{\text{input}}\times F \\]

1.0

Neutral

0.8

20% attenuation

0.6

40% attenuation

0.4

60% attenuation

0.2

80% attenuation

0.0

Black

Illustrative multiplication of a terrain color without tint.

The operation must preserve the underlying terrain color proportions when tint is absent.

It does not control shade mixing, shadow intensity or minimum brightness. Those responsibilities belong to `terrain_shading`.

### **C.4 Shadow tint**

Optional tint modifies the color balance of shaded terrain. Its influence increases with darkness and disappears at neutral illumination.

Tint remains a compositing parameter and is outside the scope of the terrain shading redesign.


## **4. End-to-end control responsibilities**

| User objective                         | Responsible stage |
| -------------------------------------- | ----------------- |
| Adapt illumination to regional terrain | Data pipeline     |
| Control cast-shadow character          | Data pipeline     |
| Control ambient differentiation        | Data pipeline     |
| Control Shade 1 contribution           | Render factor     |
| Control Shade 2 contribution           | Render factor     |
| Control overall shadow intensity       | Render factor     |
| Limit maximum shading attenuation      | Render factor     |
| Apply shading to terrain colors        | Compositing       |
| Control shadow tint                    | Compositing       |

