"""Provide registered operations for combining map surfaces and factors.

Use compositing operations to overlay snow and vegetation, apply terrain
shading, blend alternate color treatments and tune final map tones.
Spatial factors act as per-pixel controls rather than uniform adjustments.

CompositingEngine owns ordered dispatch, factor conditioning and final
band-first uint8 conversion. This library implements individual algorithms
that read or update tile-local RGB surfaces and named working buffers.
Operations generally consume (H, W, 3) RGB arrays and (H, W, 1) factors.
The register_op decorator publishes operation metadata and parameter schemas
for downstream configuration and editor tooling, and annotates failures
without changing their exception type.
"""

from copy import deepcopy
from dataclasses import dataclass, field
from functools import wraps
from typing import Any, Callable, Dict, List, TYPE_CHECKING

from landweaverserver.common.errors import JobError
from landweaverserver.common.keys import BlendSpec

import numpy as np
from landweaverserver.render.utils import print_once

if TYPE_CHECKING:
    from landweaverserver.render.compositing_engine import CompositingEngine


# compositing_library.py

@dataclass(slots=True)
class OpMetadata:
    """Describe a registered compositing operation and its configuration contract.

    Attributes:
        func: Wrapped operation implementation dispatched by CompositingEngine.
        required_attrs: Required attributes of the blend specification.
        required_params: Required names from both parameter namespaces.
        description: Operation docstring captured at registration.
        param_schema: Cerberus rules for user operation parameters.
        system_param_schema: Cerberus rules for system operation parameters.
    """
    func: Callable
    # Attributes required on the BlendSpec object (e.g., 'buffer', 'input_surfaces')
    required_attrs: List[str]
    # Required parameter names derived from the two parameter namespaces.
    required_params: List[str]
    description: str
    # Cerberus parameter rules, including optional presentation metadata.
    param_schema: dict[str, dict[str, Any]] = field(default_factory=dict)
    system_param_schema: dict[str, dict[str, Any]] = field(default_factory=dict)


COMPOSITING_REGISTRY: Dict[str, OpMetadata] = {}


def register_op(
    name: str,
    required_attrs: List[str] | None = None,
    *,
    param_schema: dict[str, dict[str, Any]] | None = None,
    system_param_schema: dict[str, dict[str, Any]] | None = None,
) -> Callable[[Callable[..., None]], Callable[..., None]]:
    """Register a compositing operation, preserving its failure context.

    Args:
        name: Registered operation name.
        required_attrs: Required attributes on the operation specification.
        param_schema: Optional Cerberus field rules for operation parameters,
            including presentation metadata. Registration stores a separate
            copy; it does not perform runtime parameter validation.
        system_param_schema: Corresponding rules for ``spec.system_params``.

    Returns:
        Decorator that registers the operation and wraps its implementation.

    Raises:
        TypeError: If the parameter schema is not a dictionary of field rules.
    """
    schemas = {}
    for namespace, schema in (("param_schema", param_schema),
                              ("system_param_schema", system_param_schema)):
        if schema is not None and (
            not isinstance(schema, dict)
            or any(not isinstance(key, str) or not key.strip()
                   or not isinstance(rules, dict)
                   for key, rules in schema.items())
        ):
            raise TypeError(f"Operation {name!r} {namespace} must map parameter names to rule dictionaries.")
        schemas[namespace] = deepcopy(schema) if schema is not None else {}
    required_params = list(dict.fromkeys(
        key for schema in schemas.values() for key, rules in schema.items()
        if rules.get("required") is True
    ))

    def decorator(func):
        @wraps(func)
        def wrapper(buffers, surfaces, factors, factor, spec, ctx):
            try:
                return func(buffers, surfaces, factors, factor, spec, ctx)
            except Exception as exc:
                if hasattr(exc, "add_note"):
                    exc.add_note(
                        f"Compositing operation: {name!r} "
                        f"(buffer={getattr(spec, 'buffer', None)!r})"
                    )
                raise

        COMPOSITING_REGISTRY[name] = OpMetadata(
            func=wrapper,
            required_attrs=required_attrs or [],
            required_params=required_params.copy(),
            description=func.__doc__ or "",
            param_schema=deepcopy(schemas["param_schema"]),
            system_param_schema=deepcopy(schemas["system_param_schema"]),
        )
        return wrapper

    return decorator


def _require_input_surfaces(spec, op: str, count: int = 1) -> None:
    """Require configured surface references needed by a compositing operation."""
    actual = len(spec.input_surfaces or [])
    if actual < count:
        raise JobError(
            f"Compositing op '{op}' requires at least {count} input surface(s); "
            f"configured {actual}."
        )


def _require_factor(factor, spec, op: str) -> None:
    """Require a factor when the operation has no meaningful fallback."""
    if factor is None:
        raise JobError(
            f"Compositing op '{op}' requires factor '{spec.factor}', "
            "but it is unavailable."
        )


def _require_param(params: dict, key: str, op: str) -> None:
    """Require a compositing parameter that has no safe default."""
    if key not in params:
        raise JobError(
            f"Compositing op '{op}' is missing required parameter '{key}'."
        )


def _rgb_color_schema(*, required: bool) -> dict[str, Any]:
    """Describe an RGB triplet using the shared numeric-list editor.

    Args:
        required: Whether the operation requires this parameter.

    Returns:
        Independent Cerberus field rules with RGB component labels.
    """
    return {
        "type": "list", "required": required,
        "minlength": 3, "maxlength": 3,
        "schema": {"type": "number", "min": 0, "max": 255,
                   "meta": {"slider_step": 1}},
        "meta": {"item_labels": ["R", "G", "B"]},
    }


# Rec. 709 luma weights are shared by tint normalization and brightness protection.
_TINT_LUMA_WEIGHTS = np.array([0.2126, 0.7152, 0.0722], dtype=np.float32)
_NEUTRAL_TINT = np.full(3, 255.0, dtype=np.float32)


def _tint_channel_ratios(value: object) -> np.ndarray:
    """Validate an RGB tint and return approximate luminance-neutral ratios.

    Args:
        value: Three numeric RGB components, each between zero and 255.

    Returns:
        np.ndarray: Three channel multipliers with weighted mean equal to one.

    Raises:
        JobError: If the tint is malformed, out of range, or black.
    """
    try:
        tint = np.asarray(value, dtype=np.float32)
    except (TypeError, ValueError, OverflowError) as exc:
        raise JobError("Compositing op 'multiply' tint must be three RGB numbers.") from exc

    if (tint.shape != (3,) or not np.all(np.isfinite(tint))
            or np.any(tint < 0.0) or np.any(tint > 255.0)):
        raise JobError("Compositing op 'multiply' tint must contain three finite RGB "
                       "numbers in the range 0..255.")

    brightness = float(np.dot(tint, _TINT_LUMA_WEIGHTS))
    if brightness <= 0.0:
        raise JobError("Compositing op 'multiply' tint cannot be black; "
                       "use a neutral gray or omit tint instead.")

    return tint / brightness


def _multiply_rgb(current: np.ndarray, factor: np.ndarray, tint: object) -> np.ndarray:
    """Apply the shared multiplication and shadow-tint calculation."""
    if tint is None:
        return current * factor
    ratios = _tint_channel_ratios(tint)
    if np.all(np.asarray(tint) == np.asarray(tint)[0]):
        return current * factor
    attenuation = np.clip(1.0 - factor, 0.0, 1.0)
    channel_multiplier = 1.0 + attenuation * (ratios.reshape(1, 1, 3) - 1.0)
    return (current * factor) * channel_multiplier


def _rgb_luma(rgb: np.ndarray) -> np.ndarray:
    """Calculate gamma-encoded Rec. 709 luma as an HWC singleton plane."""
    return (rgb[..., 0:1] * _TINT_LUMA_WEIGHTS[0]
            + rgb[..., 1:2] * _TINT_LUMA_WEIGHTS[1]
            + rgb[..., 2:3] * _TINT_LUMA_WEIGHTS[2])


class CompositingLibrary:
    """Combine rendered surfaces and effects into the final map.
    
    Start with a color surface, then blend additional surfaces or use factors
    to vary shading, color, and opacity across the map. Typical uses include
    combining dry and humid terrain palettes, introducing snow or vegetation,
    and applying hillshade without losing the underlying colors.
    
    Operations execute in order. Use a working buffer for successive changes,
    and finish with ``output_buffer`` to select the rendered image.
    
    Technical:
        Surfaces and buffers are normally ``(H, W, 3)`` RGB arrays, and
        per-pixel factors are normally ``(H, W, 1)``. Operations update the
        supplied collections instead of returning new images directly.
    """

    @staticmethod
    @register_op("create_buffer", required_attrs=["buffer"],
                 param_schema={"color": _rgb_color_schema(required=False)})
    def create_buffer(
            buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray],
            factors: dict[str, np.ndarray], factor: np.ndarray | None,
            spec: BlendSpec, ctx: "CompositingEngine",
    ) -> None:
        """Start a buffer from a rendered surface or a solid color.
        
        Use an existing surface to begin a normal map composition, or fill the
        buffer with a single color when building a background or testing an effect.
        Later pipeline operations can modify the new buffer independently.
        
        Configuration:
            color:
                Optional RGB fill color as ``[red, green, blue]`` in the 0–255
                range. For example, ``[255, 255, 255]`` creates white. Omit it
                to copy the first input surface instead.
        
        Technical:
            Writes to ``spec.buffer``. If ``color`` is absent, copies the first
            ``spec.input_surfaces`` entry; a source surface is then required.
            The generated solid-color buffer uses ``float32`` values.
            Creates or replaces the named working buffer.

        Args:
            buffers: Named mutable RGB working buffers.
            surfaces: Named RGB surfaces.
            factors: Available factor arrays.
            factor: Selected spatial factor, if any.
            spec: Operation specification with buffer and source settings.
            ctx: Rendering context, including target image dimensions.
        """
        # 1. Option A: Create from a constant color (Tuning Mode)
        # Check if 'color' is provided in the YAML params (e.g., [255, 255, 255])
        fill_color = spec.params.get("color")

        if fill_color is not None:
            # Create a solid RGB block of the target shape
            # We use the same float32 standard as the rest of the engine
            buffers[spec.buffer] = np.full((*ctx.target_shape, 3), fill_color, dtype=np.float32)
            return

        # 2. Option B: Create from an existing surface (Standard Mode)
        if not spec.input_surfaces:
            raise JobError(
                "Compositing op 'create_buffer' requires either an input surface "
                "or a 'color' parameter."
            )

        src = surfaces.get(spec.input_surfaces[0])
        _validate_spatial(src, spec.input_surfaces[0], ctx.target_shape)
        buffers[spec.buffer] = src.copy()

        canvas_dbg = buffers[spec.buffer]

        """print_once("create_buffer {spec.buffer}", f"create_buffer {spec.buffer}: "
                                                  f"shape={canvas_dbg.shape}, "
                                                  f"min={canvas_dbg.min()}, max="
                                                  f"{canvas_dbg.max()}, "
                                                  f"mean={canvas_dbg.mean(axis=(0, 1))}", )"""

    @staticmethod
    @register_op("blend_surfaces", required_attrs=["output_surface", "input_surfaces", "factor"])
    def blend_surfaces(
            buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray],
            factors: dict[str, np.ndarray], factor: np.ndarray | None,
            spec: BlendSpec, ctx: "CompositingEngine",
    ) -> None:
        """Create a new surface by blending two existing color surfaces.
        
        Use this to combine alternate terrain palettes or other map treatments
        according to a spatial factor. A factor of 0 shows the first surface; 1
        shows the second; intermediate values produce smooth transitions.
        Neither original surface is changed.
        
        Technical:
            Reads the first two ``spec.input_surfaces`` and writes the result to
            ``spec.output_surface`` using per-pixel linear interpolation.
            Adds the blended result to the surface collection.

        Args:
            buffers: Named mutable RGB working buffers.
            surfaces: Named RGB surfaces.
            factors: Available factor arrays.
            factor: Per-pixel blend factor.
            spec: Operation specification with source and output names.
            ctx: Rendering context, including target image dimensions.
        """
        _require_input_surfaces(spec, "blend_surfaces", count=2)
        _require_factor(factor, spec, "blend_surfaces")

        p_a = surfaces.get(spec.input_surfaces[0])
        p_b = surfaces.get(spec.input_surfaces[1])
        _validate_spatial(p_a, spec.input_surfaces[0], ctx.target_shape)
        _validate_spatial(p_b, spec.input_surfaces[1], ctx.target_shape)

        # (H, W, 3) blended by (H, W, 1)
        surfaces[spec.output_surface] = p_a + factor * (p_b - p_a)

    @staticmethod
    @register_op("multiply", required_attrs=["buffer", "factor"],
                 param_schema={"tint": _rgb_color_schema(required=False)})
    def multiply(
            buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray],
            factors: dict[str, np.ndarray], factor: np.ndarray | None,
            spec: BlendSpec, ctx: "CompositingEngine",
    ) -> None:
        """Multiply RGB colors by a spatial factor, optionally tinting attenuation.

        A factor of one leaves the buffer unchanged. Below one it darkens the
        buffer; above one it brightens the buffer, subject to RGB clipping.
        Optional ``tint`` changes the *color balance* of attenuation without
        introducing a new surface or changing the factor signal.

        Configuration:
            tint:
                Optional RGB triplet ``[red, green, blue]`` in the range
                0..255. Neutral grays (including ``[255, 255, 255]``) produce
                ordinary multiplication. A cool blue-gray such as
                ``[184, 196, 212]`` shifts attenuation toward blue while
                approximately preserving its luminance. Omit for the exact
                legacy multiplication calculation. All-black is invalid.

        Technical:
            Tint is normalized to unit Rec. 709-weighted brightness; the
            relative channel bias is weighted by ``clip(1-factor, 0, 1)``.
            Fully illuminated pixels and pixels being brightened are untinted.
            Black factors remain black. Neutral settings take the unmodified
            legacy code path. Multiplication is clipped to 0..255 as before.
            Replaces the buffer with multiplied RGB values.

        Args:
            buffers: Named mutable RGB working buffers.
            surfaces: Named RGB surfaces (unused).
            factors: Available factor arrays (unused).
            factor: Per-pixel scalar multiplier.
            spec: Operation specification containing buffer and optional tint.
            ctx: Rendering context including target image dimensions.
        """
        _require_factor(factor, spec, "multiply")
        current = buffers.get(spec.buffer)
        _validate_spatial(current, spec.buffer, ctx.target_shape)
        """print_once("before mult",
                   f"Before: {current[..., 0].mean()},{current[..., 1].mean()},"
                   f"{current[..., 2].mean()}")"""

        result = _multiply_rgb(current, factor, spec.params.get("tint"))

        buffers[spec.buffer] = np.clip(result, 0, 255)
        """print_once("after mult",
                   f"After: {buffers[spec.buffer][..., 0].mean()},"
                   f"{buffers[spec.buffer][..., 1].mean()},{buffers[spec.buffer][..., 2].mean()}")"""

    @staticmethod
    @register_op("protected_multiply", required_attrs=["buffer", "factor"],
                 param_schema={
                     "min_brightness": {
                         "type": "number", "required": True, "min": 0.0, "max": 1.0,
                         "meta": {"slider_step": 0.01,
                                  "slider_legend": {"min": "None", "max": "Maximum protection"}},
                     },
                     "tint": _rgb_color_schema(required=False),
                 })
    def protected_multiply(
            buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray],
            factors: dict[str, np.ndarray], factor: np.ndarray | None,
            spec: BlendSpec, ctx: "CompositingEngine",
    ) -> None:
        """Apply terrain illumination while protecting dark surface colors.

        Bright surfaces can receive deep shadows while dark surfaces retain
        enough brightness for legibility. Protection never brightens the
        original surface and does not modify the source factor.

        Configuration:
            min_brightness:
                Absolute output brightness threshold in [0, 1]. For example,
                0.16 corresponds to approximately RGB (41, 41, 41) for gray.
                Pixels already below the threshold retain their original color.
                Zero disables protection; one preserves the original surface.
            tint:
                Optional RGB shadow tint, with the same interpretation as
                multiply. Protection reduces tint along with shading when
                necessary. All-black tint is invalid.

        Technical:
            Uses Rec. 709 weighted gamma-encoded RGB (luma), not physical
            luminance. Untinted shading limits the scalar multiplier; tinted
            shading blends the clipped multiplication result toward the
            original RGB only as needed. The threshold is a hard floor, so
            protected pixels may lose tonal differentiation. The input factor
            must be finite and normalized to [0, 1]. No color-space conversion
            or spatial processing is performed.
            Replaces the target buffer with protected RGB values.

        Args:
            buffers: Named mutable RGB working buffers.
            surfaces: Named RGB surfaces (unused).
            factors: Available factor arrays (unused).
            factor: Normalized HWC singleton illumination factor.
            spec: Operation specification containing buffer and parameters.
            ctx: Rendering context containing target image dimensions.

        Raises:
            JobError: If a required parameter or factor is invalid.
        """
        op = "protected_multiply"
        _require_factor(factor, spec, op)
        _require_param(spec.params, "min_brightness", op)
        unexpected = sorted(set(spec.params) - {"min_brightness", "tint"})
        if unexpected:
            raise JobError(f"Compositing op '{op}' has unsupported parameters: {unexpected}.")
        try:
            minimum = float(spec.params["min_brightness"])
        except (TypeError, ValueError, OverflowError) as exc:
            raise JobError(f"Compositing op '{op}' min_brightness must be numeric.") from exc
        if not 0.0 <= minimum <= 1.0:
            raise JobError(f"Compositing op '{op}' min_brightness must be in 0..1.")
        current = buffers.get(spec.buffer)
        _validate_spatial(current, spec.buffer, ctx.target_shape)
        if current.ndim != 3 or current.shape[-1] != 3:
            raise JobError(f"Compositing op '{op}' requires an RGB buffer.")
        if (factor.shape != (*ctx.target_shape, 1) or not np.isfinite(factor).all()
                or factor.min() < 0.0 or factor.max() > 1.0):
            raise JobError(f"Compositing op '{op}' requires a finite (H, W, 1) factor in 0..1.")
        tint = spec.params.get("tint")
        # Validate tint even at the endpoints; do not silently ignore bad settings.
        if tint is not None:
            _tint_channel_ratios(tint)
        if minimum == 0.0:
            buffers[spec.buffer] = np.clip(_multiply_rgb(current, factor, tint), 0, 255)
            return
        if minimum == 1.0:
            buffers[spec.buffer] = np.clip(current, 0, 255)
            return

        original = _rgb_luma(current)
        threshold = np.float32(minimum * 255.0)
        if tint is None or np.all(np.asarray(tint) == np.asarray(tint)[0]):
            # Divide by max(original, threshold) to avoid zero denominators
            # and cap the minimum multiplier at one without a second pass.
            effective = np.maximum(original, threshold)
            np.divide(threshold, effective, out=effective)
            np.maximum(factor, effective, out=effective)
            buffers[spec.buffer] = np.clip(current * effective, 0, 255)
            return

        result = _multiply_rgb(current, factor, tint)
        np.clip(result, 0, 255, out=result)
        shaded = _rgb_luma(result)
        target = np.minimum(original, threshold)
        # Tint can slightly increase luma on strongly colored surfaces.
        # Restore the original pixel when that occurs or when it is already
        # below the threshold, rather than brightening it through shading.
        restore = (original <= threshold) | (shaded > original)
        deficit = np.maximum(target - shaded, 0.0)
        available = original - shaded
        fraction = np.zeros_like(original)
        np.divide(deficit, available, out=fraction, where=available > 0.0)
        np.clip(fraction, 0, 1, out=fraction)
        result += fraction * (current - result)
        np.copyto(result, current, where=restore)
        np.clip(result, 0, 255, out=result)
        buffers[spec.buffer] = result

    @staticmethod
    @register_op("blend_overlay")
    def blend_overlay(
            buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray],
            factors: dict[str, np.ndarray], factor: np.ndarray | None,
            spec: BlendSpec, ctx: "CompositingEngine",
    ) -> None:
        """Overlay a color surface onto the current map using a factor.
        
        Use this to introduce snow, vegetation, water, or other mapped colors
        without replacing the entire image. A factor of 0 leaves the existing
        map untouched; 1 fully applies the overlay; intermediate values blend
        the two colors smoothly.
        
        Technical:
            Interpolates between ``spec.buffer`` and the first surface in
            ``spec.input_surfaces``. It is equivalent to ``alpha_over`` in the
            current implementation; it is not premultiplied-alpha compositing.
            Replaces the selected buffer with the blend.

        Args:
            buffers: Named mutable RGB working buffers.
            surfaces: Named RGB surfaces.
            factors: Available factor arrays.
            factor: Per-pixel overlay contribution.
            spec: Operation specification identifying buffer and surface.
            ctx: Rendering context, including target image dimensions.
        """
        _require_input_surfaces(spec, "blend_overlay")
        _require_factor(factor, spec, "blend_overlay")
        target = surfaces.get(spec.input_surfaces[0])
        current = buffers.get(spec.buffer)
        _validate_spatial(target, spec.input_surfaces[0], ctx.target_shape)
        _validate_spatial(current, spec.buffer, ctx.target_shape)
        buffers[spec.buffer] = _lerp_math(current, target, factor)

    @staticmethod
    @register_op("alpha_over")
    def alpha_over(
            buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray],
            factors: dict[str, np.ndarray], factor: np.ndarray | None,
            spec: BlendSpec, ctx: "CompositingEngine",
    ) -> None:
        """Overlay a color surface with a per-pixel blend factor.
        
        Use ``alpha_over`` when an environmental mask or other factor determines
        how much of a new surface appears over the current map. A factor of 0
        preserves the map; 1 shows the new surface; intermediate values blend.
        It currently produces the same result as ``blend_overlay``.
        
        Technical:
            This is an alias of ``blend_overlay`` implemented as linear RGB
            interpolation, not premultiplied-alpha compositing. It uses the
            first ``spec.input_surfaces`` entry and updates ``spec.buffer``.
            Replaces the selected buffer with the blend.

        Args:
            buffers: Named mutable RGB working buffers.
            surfaces: Named RGB surfaces.
            factors: Available factor arrays.
            factor: Per-pixel overlay contribution.
            spec: Operation specification identifying buffer and surface.
            ctx: Rendering context, including target image dimensions.
        """
        # This is the same math as blend_overlay. It is a synonym.
        _require_input_surfaces(spec, "alpha_over")
        _require_factor(factor, spec, "alpha_over")
        target = surfaces.get(spec.input_surfaces[0])
        current = buffers.get(spec.buffer)
        _validate_spatial(target, spec.input_surfaces[0], ctx.target_shape)
        _validate_spatial(current, spec.buffer, ctx.target_shape)
        buffers[spec.buffer] = _lerp_math(current, target, factor)

    @staticmethod
    @register_op("blend_buffers", required_attrs=["buffer", "merge_buffer", "factor"])
    def blend_buffers(
            buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray],
            factors: dict[str, np.ndarray], factor: np.ndarray | None,
            spec: BlendSpec, ctx: "CompositingEngine",
    ) -> None:
        """Combine two working map images using a spatial factor.
        
        Use this when different branches of the rendering pipeline have produced
        separate images that should be merged. A factor of 0 keeps the first
        buffer, 1 selects the second, and intermediate values blend them.
        The second buffer remains available for reuse.
        
        Technical:
            ``spec.buffer`` is the base image and ``spec.merge_buffer`` is the
            second image. The result replaces ``spec.buffer``.
            Replaces the base buffer with the merged image.

        Args:
            buffers: Named mutable RGB working buffers.
            surfaces: Named RGB surfaces.
            factors: Available factor arrays.
            factor: Per-pixel blend factor.
            spec: Operation specification identifying both buffers.
            ctx: Rendering context, including target image dimensions.
        """
        under = buffers.get(spec.buffer)
        over = buffers.get(spec.merge_buffer)

        _validate_spatial(under, spec.buffer, ctx.target_shape)
        _validate_spatial(over, spec.merge_buffer, ctx.target_shape)

        _require_factor(factor, spec, "blend_buffers")

        buffers[spec.buffer] = under + factor * (over - under)

    @staticmethod
    @register_op("specular_highlights", required_attrs=["buffer", "factor"],
                 system_param_schema={
                     "color": _rgb_color_schema(required=True),
                     "intensity": {
                         "type": "number", "required": False, "min": 0, "max": 3,
                         "meta": {"slider_legend": {"min": "Off", "max": "Strong"},
                                  "slider_step": 0.01},
                     },
                 })
    def specular_highlights(
            buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray],
            factors: dict[str, np.ndarray], factor: np.ndarray | None,
            spec: BlendSpec, ctx: "CompositingEngine",
    ) -> None:
        """Add localized colored highlights to the map image.
        
        Use a highlight factor to simulate bright reflections or glints in
        selected areas, such as water. The factor controls where highlights
        appear; the configured color and intensity control their appearance.
        Excessive highlights may clip bright image areas.
        
        Configuration:
            color:
                Required RGB highlight color as ``[red, green, blue]`` in the
                0–255 range. Pale colors produce gentler reflections; the factor
                controls where the color is added.
        
            intensity:
                Strength of the added highlight. Defaults to 1; 0 disables the
                effect, values below 1 soften it, and values above 1 brighten it.
                High values may clip highlights.
        
        Technical:
            Reads ``color`` and ``intensity`` from ``spec.system_params`` rather
            than ``spec.params``. Adds ``factor * color * intensity`` to the
            destination buffer, then clips RGB channels to 0–255.
            Updates the buffer with added highlights.

        Args:
            buffers: Named mutable RGB working buffers.
            surfaces: Named RGB surfaces.
            factors: Available factor arrays.
            factor: Per-pixel highlight strength.
            spec: Operation specification with system parameters.
            ctx: Rendering context, including target image dimensions.
        """
        _require_factor(factor, spec, "specular_highlights")
        current = buffers.get(spec.buffer)
        _validate_spatial(current, spec.buffer, ctx.target_shape)

        _require_param(spec.system_params, "color", "specular_highlights")
        color = np.array(spec.system_params["color"], dtype="float32").reshape(1, 1, 3)

        # Optional: 1.0 preserves the existing configured reflection strength.
        intensity = float(spec.system_params.get("intensity", 1.0))
        if intensity < 0.0:
            raise JobError(
                "Compositing op 'specular_highlights' parameter 'intensity' "
                f"must be >= 0; got {intensity}."
            )

        reflection = (factor * color) * intensity
        buffers[spec.buffer] = np.clip(current + reflection, 0, 255)

    @staticmethod
    @register_op(
        "adjust_tone",
        required_attrs=["buffer"],
        param_schema={
            "brightness": {
                "type": "number", "required": True, "min": -255, "max": 255,
                "meta": {"slider_legend": {"min": "Darker", "mid": "|", "max": "Brighter"},
                         "slider_step": 1},
            },
            "contrast": {
                "type": "number", "required": True, "min": 0, "max": 3,
                "meta": {"slider_legend": {"min": "Flat", "max": "Sharp"},
                         "slider_step": 0.01},
            },
        },
    )
    def adjust_tone(
            buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray],
            factors: dict[str, np.ndarray], factor: np.ndarray | None,
            spec: BlendSpec, ctx: "CompositingEngine",
    ) -> None:
        """Fine-tune the finished map's overall brightness and contrast.
        
        Use this near the end of the pipeline to improve tonal balance after
        shading and overlays have been combined. Brightness shifts the image
        lighter or darker; contrast increases or reduces the separation between
        light and dark colors. Large changes can flatten or clip detail.
        
        Configuration:
            brightness:
                Offset added to all RGB channels in 0–255 units. Zero is neutral;
                positive values lighten the image and negative values darken it.
                Use small changes to avoid clipping.
        
            contrast:
                Contrast multiplier around middle gray. One is neutral; values
                below 1 soften differences and values above 1 strengthen them.
                Zero produces uniform middle gray. Must be nonnegative.
        
        Technical:
            Brightness is applied before contrast, which is centered on
            127.5. The result is clipped to 0–255. Both parameters are required
            and must be finite.
            Replaces the buffer with the tone-adjusted image.

        Args:
            buffers: Named mutable RGB working buffers.
            surfaces: Named RGB surfaces.
            factors: Available factor arrays.
            factor: Selected spatial factor, if any.
            spec: Operation specification identifying buffer and parameters.
            ctx: Rendering context, including target image dimensions.
        """
        current = _require_buffer(
            buffers, spec.buffer, context="adjust_tone", spec=spec
        )
        _validate_spatial(current, spec.buffer, ctx.target_shape)

        _require_param(spec.params, "brightness", "adjust_tone")
        _require_param(spec.params, "contrast", "adjust_tone")

        brightness = float(spec.params["brightness"])
        contrast = float(spec.params["contrast"])

        if not np.isfinite(brightness):
            raise JobError(
                "Compositing op 'adjust_tone' parameter 'brightness' must be finite."
            )
        if not np.isfinite(contrast) or contrast < 0.0:
            raise JobError(
                "Compositing op 'adjust_tone' parameter 'contrast' must be finite "
                f"and >= 0; got {contrast}."
            )

        adjusted = current + brightness
        adjusted = (adjusted - 127.5) * contrast + 127.5
        buffers[spec.buffer] = np.clip(adjusted, 0.0, 255.0)

    @staticmethod
    @register_op("output_buffer", required_attrs=["buffer"])
    def output_buffer(
            buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray],
            factors: dict[str, np.ndarray], factor: np.ndarray | None,
            spec: BlendSpec, ctx: "CompositingEngine",
    ) -> None:
        """Select which working image becomes the final rendered map.
        
        Place this operation after the desired blending, shading, and tone
        adjustments. It identifies the completed buffer for output; it does
        not change the colors or recalculate pixels.
        
        Technical:
            Assigns the buffer named by ``spec.buffer`` to the reserved
            ``__final_output__`` entry. The source buffer must already exist.
            The assignment shares the existing array rather than copying it.
            Registers the final output buffer.

        Args:
            buffers: Named mutable RGB working buffers.
            surfaces: Named RGB surfaces.
            factors: Available factor arrays.
            factor: Selected spatial factor, if any.
            spec: Operation specification identifying the output buffer.
            ctx: Rendering context, including target image dimensions.
        """
        src_name = spec.buffer
        if src_name not in buffers:
            raise JobError(
                f"Compositing op 'output_buffer' references buffer '{src_name}', "
                "but it has not been initialized."
            )
        buffers["__final_output__"] = buffers[src_name]

    @staticmethod
    @register_op("gradient_fill", param_schema={
        "color_0": _rgb_color_schema(required=True),
        "color_1": _rgb_color_schema(required=True),
    })
    def gradient_fill(
            buffers: dict[str, np.ndarray], surfaces: dict[str, np.ndarray],
            factors: dict[str, np.ndarray], factor: np.ndarray | None,
            spec: BlendSpec, ctx: "CompositingEngine",
    ) -> None:
        """Replace part of the map with a two-color spatial gradient.
        
        Use a continuous factor to create a smooth color transition inside a
        selected region, such as varying color across a water or terrain feature.
        The factor chooses the color: 0 uses ``color_0`` and 1 uses ``color_1``.
        A separate mask determines which pixels are replaced.
        
        Configuration:
            color_0:
                Required RGB color at factor value 0, written as
                ``[red, green, blue]`` in the 0–255 range. Choose with
                ``color_1`` to define the full transition.
        
            color_1:
                Required RGB color at factor value 1, written as
                ``[red, green, blue]`` in the 0–255 range. Intermediate factor
                values blend between the two colors.
        
        Technical:
            Replaces pixels in ``spec.buffer`` where the separate
            ``spec.mask_nm`` factor is greater than 0.1; other pixels remain
            unchanged. Both color parameters and the interpolation factor are
            required.
            Replaces pixels selected by the mask.

        Args:
            buffers: Named mutable RGB working buffers.
            surfaces: Named RGB surfaces.
            factors: Available factor arrays, including the region mask.
            factor: Per-pixel color interpolation factor.
            spec: Operation specification with mask and color settings.
            ctx: Rendering context, including target image dimensions.
        """
        _require_param(spec.params, "color_0", "gradient_fill")
        _require_param(spec.params, "color_1", "gradient_fill")
        _require_factor(factor, spec, "gradient_fill")

        if not spec.mask_nm:
            raise JobError(
                "Compositing op 'gradient_fill' requires a mask factor."
            )

        current = _require_buffer(
            buffers, spec.buffer, context="gradient_fill", spec=spec
        )
        mask = factors.get(spec.mask_nm)
        if mask is None:
            raise JobError(
                f"Compositing op 'gradient_fill' requires mask factor "
                f"'{spec.mask_nm}', but it is unavailable."
            )

        # color_0 matches factor=0, color_1 matches factor=1
        c0 = np.array(spec.params["color_0"], dtype=np.float32).reshape(1, 1, 3)
        c1 = np.array(spec.params["color_1"], dtype=np.float32).reshape(1, 1, 3)

        gradient = (c0 * (1.0 - factor)) + (c1 * factor)

        # Masked replace
        buffers[spec.buffer] = np.where(mask > 0.1, gradient, current)


# --- Internal Validation ---
def _validate_spatial(arr: np.ndarray, label: str, target_hw: tuple):
    if arr is None:
        raise JobError(
            f"Required compositing surface/buffer '{label}' is unavailable."
        )
    if arr.shape[:2] != target_hw:
        raise ValueError(f"Spatial Mismatch: '{label}' is {arr.shape[:2]}, expected {target_hw}")
    if arr.ndim != 3 or arr.shape[2] != 3:
        # We allow 4 for RGBA but prefer 3 for this standard pipeline
        if arr.shape[2] != 4:
            raise ValueError(f"Channel Mismatch: '{label}' is {arr.shape}, expected (H, W, 3)")


# ---  Utilities ---
def _lerp_math(current, target, factor):
    """Internal optimized lerp math."""
    return current + factor * (target - current)


def _require_buffer(buffers, key, context, spec):
    """Resolve an initialized working buffer or report a job-scoped error.

    Args:
        buffers: Working buffers keyed by name.
        key: Required buffer name.
        context: Operation name used in error diagnostics.
        spec: Blend specification supplied by the caller (unused here).

    Returns:
        The existing buffer array.

    Raises:
        JobError: If the name is absent or has not been initialized.
    """
    if not key:
        raise JobError(
            f"Compositing op '{context}' is missing its required buffer."
        )
    if key not in buffers:
        raise JobError(
            f"Compositing op '{context}' references buffer '{key}', "
            "but it has not been initialized."
        )
    return buffers[key]


def export_parameter_schemas() -> dict[str, Any]:
    """Publish registered compositing contracts under their catalog keys.

    Returns:
        Operation contracts with separate ``params`` and ``system_params``
        namespaces, including empty schemas for parameterless operations.
    """
    contracts: dict[str, Any] = {}
    for metadata in COMPOSITING_REGISTRY.values():
        key = f"compositing_library.{metadata.func.__qualname__}"
        if key in contracts:
            raise ValueError(f"Duplicate operation catalog key: {key}")
        contracts[key] = {
            "params": deepcopy(metadata.param_schema),
            "system_params": deepcopy(metadata.system_param_schema),
        }
    return contracts
