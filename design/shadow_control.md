LandWeaver — Terrain Shading Tonal Range Specification
1. Objective
Restore the artistic flexibility of the original terrain shader while retaining the simpler controls and surface-aware brightness protection of the current architecture.

The revised shader must allow the user to:
- Darken lighter shadows to strengthen terrain morphology.
- Lighten deep shadows to preserve visible terrain detail.
- Independently adjust detail and broad illumination contributions.
- Prevent excessive darkening of the underlying map colors.
- Preserve fully illuminated surfaces.
The solution introduces one additional parameter, shadow_floor, to the existing terrain_shading factor operation.
2. Design rationale
The original shader combined a power curve with continuous tonal remapping:
shaped = np.power(combined, 2.0)intensity = np.power(shaped, shadow_strength)result = min_brightness + (1.0 - min_brightness) * intensity



This is confirmed by the original implementation in factor_library_old.py. 
factor_library_old.py

The current shader retains the power curve through gamma, but no longer provides continuous tonal remapping.

The existing protected_multiply operation addresses absolute surface brightness, not the tonal distribution of the illumination factor.

Both capabilities are desirable and serve different purposes.
3. Revised terrain_shading operation
3.1 Parameters
Parameter	Range	Action
s1_strength	0–1	Unchanged
s2_strength	0–1	Unchanged
blend_mode	darken, multiply	Unchanged
input_scale	Positive	Unchanged
gamma	0.1–6.0	Unchanged
shadow_floor	0–1	New

3.2 New parameter: shadow_floor
Controls the lower endpoint of the illumination factor through continuous tonal remapping.
Value	Behavior
0.0	No tonal remapping; current behavior
0.1	Retain at least 10% illumination
0.25	Retain at least 25% illumination
0.5	Retain at least 50% illumination
1.0	Disable terrain shading

Unlike a hard minimum, shadow_floor continuously remaps the entire illumination range. It does not clip multiple dark illumination values to an identical threshold.

The parameter represents relative illumination, not absolute RGB brightness.
3.3 Processing sequence
Retain the existing processing sequence through source blending:
1. Normalize source illumination.
2. Apply source validity masks.
3. Apply independent source strengths.
4. Combine sources using the selected blend mode.
5. Apply gamma.
6. Apply continuous shadow-floor remapping.
The revised mathematical expression is:
\[
F=f+(1-f)C^\gamma
\]

Where:
- \(C\) = combined illumination.
- \(\gamma\) = gamma.
- \(f\) = shadow floor.
- \(F\) = resulting illumination factor.
3.4 Implementation
result = np.power(combined, gamma, out=combined)if shadow_floor != 0.0:    result *= 1.0 - shadow_floor    result += shadow_floorreturn result



Use in-place NumPy operations on the existing writable Float32 combined array to avoid additional allocations.

Do not introduce another exponent, hard clipping threshold, or spatial processing operation.
4. Tonal response
Increasing gamma darkens intermediate illumination. Increasing the shadow floor lifts the darkest illumination and compresses the tonal range.

Together, these controls can produce lighter deep shadows and darker light shadows.

The following comparison uses the current Tetons gamma of 1.8 as the baseline.
Gamma

3.5

Shadow floor

0.25


Current Tetons curve

Revised curve

Input illumination




































































































Current shader




































































































Revised shader




































































































Input	Current	Revised	Change
0.10	0.016	0.250	Lighter
0.20	0.055	0.253	Lighter
0.40	0.192	0.280	Lighter
0.50	0.287	0.316	Lighter
0.60	0.399	0.375	Darker
0.70	0.526	0.465	Darker
0.80	0.669	0.593	Darker
0.90	0.827	0.769	Darker
1.00	1.000	1.000	Unchanged


This restores the tonal shaping capability of the old shader without reintroducing its hidden exponent.
5. Compositing operation: protected_multiply
No changes.

Retain the current implementation, configuration, tint handling and absolute brightness protection.

The two controls must remain conceptually distinct:
	shadow_floor	min_brightness
Operation	terrain_shading	protected_multiply
Purpose	Artistic tonal shaping	Surface legibility
Domain	Illumination factor	Rendered RGB brightness
Method	Continuous remapping	Hard protection threshold
Surface-dependent	No	Yes

shadow_floor controls how we want the shadows to look. min_brightness prevents their application from making surfaces excessively dark.
6. Rendering architecture
Detail hillshade
Fine terrain morphologyS1 strength


Broad hillshade
Cast and ambient shadowsS2 strength




Blend sources
Multiply or darken

Gamma
Control shadow intensity and midtones

New processing stageShadow floor
Continuously lift deep shadows\(F=f+(1-f)C^\gamma\)

protected_multiply
Apply illumination to RGB canvasAbsolute minimum brightness · Tint


Rendered terrain


7. Configuration
7.1 Terrain shading factor
Example configuration using the existing Tetons source strengths:
op: terrain_shading
sources:
  - hillshade_detail
  - hillshade_broad
params:
  s1_strength: 0.87
  s2_strength: 1.0
  blend_mode: multiply
  gamma: 3.5
  shadow_floor: 0.25


7.2 Compositing operation
Unchanged from the existing Tetons configuration:
- name: Hillshade
  desc: Add hillshades
  enabled: true
  op: protected_multiply
  factor: hillshade
  buffer: canvas
  params:
    min_brightness: 0.128


7.3 Compatibility
shadow_floor is optional, with a default of 0.0.

This is an unambiguous neutral default that preserves existing rendering behavior when the parameter is absent.

No configuration migration is necessary. Do not introduce aliases for the removed shadow_strength or factor-level min_brightness parameters.
8. Schema and UI
Add shadow_floor to the existing terrain_shading parameter schema.
Property	Value
Label	Shadow Floor
Type	Float
Minimum	0.0
Maximum	1.0
Default	0.0
Slider step	0.01
Left legend	None
Right legend	No shade
Position	Immediately after Gamma

Help text:
Lift the darkest terrain shadows through continuous tonal remapping. Zero preserves the original illumination curve. Higher values lighten deep shadows while keeping fully illuminated areas unchanged. Combine with higher gamma to darken lighter shadows without excessively darkening deep shadows.

Reject nonnumeric, nonfinite and out-of-range values. Do not silently clamp or substitute invalid configuration values.

Update the source docstrings and schema-derived help metadata. No custom UI code should be necessary if the existing schema-driven controls support the new parameter.
9. Reproducing the old shader
The original implementation was mathematically equivalent to:
\[
F_{\text{old}}=m+(1-m)C^{2s}
\]

The revised implementation can reproduce this factor curve by explicitly configuring:
gamma = 2.0 * old_shadow_strengthshadow_floor = old_min_brightness



For example:
Old shadow strength	Old minimum	New gamma	New shadow floor
0.5	0.30	1.0	0.30
1.0	0.30	2.0	0.30
1.5	0.30	3.0	0.30
2.0	0.30	4.0	0.30
3.0	0.30	6.0	0.30

This reproduces the original factor mathematically, subject to Float32 rounding and identical source settings. It does not necessarily reproduce the final RGB image if protected_multiply adds further protection.

The special old setting shadow_strength: 0 can be reproduced by setting shadow_floor: 1.0, which produces neutral illumination.
10. Performance requirements
The implementation must:
- Retain Float32 processing.
- Reuse the existing combined illumination array.
- Introduce no additional full-tile temporary arrays.
- Skip remapping when shadow_floor is zero.
- Perform no spatial filtering, histogram analysis or tile-dependent normalization.
The additional processing consists of one scalar multiplication and one scalar addition per pixel. The expected overhead is small but should be verified with the existing tile benchmark.
11. Regression tests
Test	Expected result
Parameter omitted	Existing output unchanged
Shadow floor = 0	Existing output unchanged
Shadow floor = 1	All illumination values equal 1
Combined illumination = 0	Output equals shadow floor
Combined illumination = 1	Output equals 1
Gamma = 1	Linear tonal remapping
Gamma above 1	Darker intermediate illumination for a fixed floor
Increasing shadow floor	Lighter illumination
Tonal ordering	Strictly monotonic mathematically for floor below 1
Both source strengths = 0	Neutral illumination
Both sources invalid	Neutral illumination
One source invalid	Other source contributes normally
Both blend modes	Correct remapping after blending
Old shader equivalence	Equivalent within Float32 tolerance
Invalid parameter	Explicit validation error
Output contract	Float32 and existing array shape
Adjacent tiles	Identical output for identical input values

Strict mathematical monotonicity does not guarantee that every distinct input remains distinguishable after floating-point rounding or final UInt8 conversion.
12. Implementation scope
Expected changes:
File	Change
render/factor_library.py	Add shadow-floor remapping and documentation
contract/schema.py	Add parameter validation and slider metadata
tests/test_terrain_shading.py	Add regression coverage

Verify that existing diagnostic and Pixel Trace mechanisms continue to work with the revised factor.

No changes to:
- protected_multiply.
- Ordinary multiplication or tint handling.
- Other factor operations.
- Rayshader or GDAL hillshade generation.
- Base layer colors.
- Photo Finish.
- Rendering pipeline architecture.
13. Initial Tetons tock
Keep the existing source strengths, blend mode and compositing settings unchanged. Experiment only with gamma and shadow floor.
Parameter	Current	Initial experiment	Experimental range
S1 strength	0.87	0.87	Unchanged
S2 strength	1.0	1.0	Unchanged
Gamma	1.8	3.5	2.5–5.0
Shadow floor	—	0.25	0.15–0.40
Minimum brightness	0.128	0.128	Unchanged

These are proposed experimental values, not calibrated defaults or results from an actual Tetons render. The optional neutral default and slider metadata are also proposed design decisions.

The acceptance criterion is visual: lighter deep shadows, darker lighter shadows, readable fine terrain detail and preservation of broad mountain morphology.

This should be a very small tick with a potentially substantial artistic improvement. We retain everything desirable about the new architecture while restoring the original shader's ability to shape the tonal range. No additional controls beyond shadow_floor are necessary at this stage.