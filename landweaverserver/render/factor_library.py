"""Raster factor operations for rendering.

Create masks, gradients, and shading signals from elevation,
slope, theme categories, noise, and other raster inputs. Factors control where
map layers appear and how strongly they impact the output.

Technical:
    Factor operations are registered by ``factor_op`` and return two-dimensional
    arrays, expanded by the decorator into the rendering storage shape.
"""

from functools import wraps
from typing import Dict, Callable, Any, TYPE_CHECKING

from landweaverserver.common.errors import JobError
from landweaverserver.render.spatial_math import normalize_step, lerp, smoothstep
from landweaverserver.render.theme_engine import refine_signal
from landweaverserver.render.utils import SAFE_FUNCTIONS, optimized_blur
import numpy as np
from scipy import ndimage

if TYPE_CHECKING:
    from landweaverserver.render.factor_engine import FactorContext



FACTOR_REGISTRY: Dict[str, Callable] = {}


def factor_op(factor_op_name: str):
    """
    Registers a Factor Op and enforces the (H, W, 1) storage contract.
    """

    def decorator(func):
        @wraps(func)
        def wrapper(data_2d, masks_2d, name, ctx):
            # The Engine passes a SimpleNamespace 'ctx' which includes the current 'spec'
            timer_key = f"Factor: {name}"
            if ctx.tmr: ctx.tmr.start(timer_key)

            # Execute the 2D math
            res_2d = func(data_2d, masks_2d, name, ctx)

            if ctx.tmr: ctx.tmr.end()

            # Promote to 3D for the storage layer firewall
            return res_2d[..., np.newaxis]

        FACTOR_REGISTRY[factor_op_name] = wrapper
        return wrapper

    return decorator


# -----------------------------------------------------------------------------
# Configuration Validation
# -----------------------------------------------------------------------------

def _require_params(name: str, op: str, params: dict, *keys: str) -> None:
    """Require configuration parameters that have no safe semantic default."""
    missing = [key for key in keys if key not in params]
    if missing:
        joined = ", ".join(repr(key) for key in missing)
        raise JobError(
            f"Factor '{name}' ({op}) is missing required parameter(s): {joined}."
        )


def _require_sources(name: str, op: str, sources, count: int = 1) -> None:
    """Require the configured source count needed by a factor operation."""
    actual = len(sources or [])
    if actual < count:
        raise JobError(
            f"Factor '{name}' ({op}) requires at least {count} source(s); "
            f"configured {actual}."
        )


def _require_nonnegative(name: str, op: str, key: str, value: float) -> None:
    """Reject negative values when zero is the neutral boundary."""
    if value < 0.0:
        raise JobError(
            f"Factor '{name}' ({op}) parameter '{key}' must be >= 0; got {value}."
        )


def _require_positive(name: str, op: str, key: str, value: float) -> None:
    """Reject non-positive configuration values used as scales or divisors."""
    if value <= 0.0:
        raise JobError(
            f"Factor '{name}' ({op}) parameter '{key}' must be > 0; got {value}."
        )


def _require_unit_interval(name: str, op: str, key: str, value: float) -> None:
    """Require a normalized configuration value in the inclusive range 0..1."""
    if not 0.0 <= value <= 1.0:
        raise JobError(
            f"Factor '{name}' ({op}) parameter '{key}' must be in the range "
            f"0..1; got {value}."
        )


# -----------------------------------------------------------------------------
# Logic Blocks
# -----------------------------------------------------------------------------

_MAX_CLUSTER_SHARPNESS = 100.0


def _density_cluster_opacity(
        density: np.ndarray, noise: np.ndarray, sharpness: float,
) -> np.ndarray:
    """Redistribute density into continuous, mean-preserving cluster opacity.

    Args:
        density: Normalized local  density in [0, 1].
        noise: Approximately uniform percentile noise in [0, 1].
        sharpness: Opacity ramp slope in [0, 100]; zero is continuous density.

    Returns:
        Float32 opacity in [0, 1], with exact density endpoints.

    Technical:
        Use a clipped linear ramp of slope ``sharpness`` over percentile
        noise. Analytically choose its offset so its integral over uniform
        noise is exactly the input density. Near zero and one, compensate for
        the truncated ramp using the area of a triangle. For intermediate
        densities use the linear part of the integral. No tile statistics,
        spatial filtering, or binary thresholding is required. The empirical
        noise distribution only approximates uniformity in local windows.
    """
    if sharpness == 0.0:
        return density

    edge = 0.5 * min(sharpness, 1.0 / sharpness)
    if sharpness <= 1.0:
        offset = density - 0.5 * sharpness
    else:
        offset = 0.5 + sharpness * (density - 1.0)

    offset = np.where(
        density < edge,
        np.sqrt((2.0 * sharpness) * density) - sharpness,
        offset,
    )
    offset = np.where(
        density > 1.0 - edge,
        1.0 - np.sqrt((2.0 * sharpness) * (1.0 - density)),
        offset,
    )
    opacity = np.clip(offset + sharpness * noise, 0.0, 1.0)
    # Protect exact endpoints against floating-point cancellation.
    return np.where(density <= 0.0, 0.0,
                    np.where(density >= 1.0, 1.0, opacity)).astype(np.float32, copy=False)


def _mapped_signal(data_2d, masks_2d, name, lib_ctx, source_key):
    """

    """
    params = lib_ctx.spec.params

    _require_params(name, "mapped_signal", params, "zero_at", "full_at")

    # 1. FETCH SOURCE
    raw_data = data_2d.get(source_key)
    if raw_data is None:
        raise JobError(
            f"Factor '{name}' (mapped_signal) requires source '{source_key}', "
            "but it is unavailable."
        )

    # 2.  BAND SELECTION
    # This logic allows multi-band rasters but selects exactly ONE plane.
    if raw_data.ndim == 3:
        band_idx = int(params.get("band", 1)) - 1
        # Check if the requested index is actually in the data
        if band_idx < 0 or band_idx >= raw_data.shape[2]:
            raise JobError(
                f"Factor '{name}' (mapped_signal) requested band {band_idx + 1} "
                f"from source '{source_key}', which has {raw_data.shape[2]} band(s)."
            )
        # Select the 2D plane explicitly
        raw_plane = raw_data[:, :, band_idx]
    else:
        # It's already a 2D array
        raw_plane = raw_data

    # ---  2D CONTRACT ---
    if raw_plane.ndim != 2:
        raise ValueError(f"UPSTREAM CONTRACT VIOLATION: After band selection, '{source_key}' "
                         f"for factor '{name}' is still {raw_plane.shape}. "
                         f"The Renderer requires strictly 2D (H,W) planes.")

    # Normalize the source interval, then optionally shape its response curve.
    remapped = normalize_step(raw_plane, float(params["zero_at"]), float(params["full_at"]))
    try:
        gamma = float(params.get("gamma", 1.0))
    except (TypeError, ValueError, OverflowError) as exc:
        raise JobError(
            f"Factor '{name}' (mapped_signal) gamma must be a finite positive number."
        ) from exc
    if not np.isfinite(gamma) or gamma <= 0.0:
        raise JobError(
            f"Factor '{name}' (mapped_signal) gamma must be a finite positive number; "
            f"got {gamma}."
        )
    if gamma != 1.0:
        remapped = np.power(remapped, gamma)

    # Optional blur, noise, and contrast refinement follows gamma shaping.
    if lib_ctx.render_cfg.raw_defs.get("refine_signal"):
        refined_2d = refine_signal(mask=remapped, params=lib_ctx.spec.params, ctx=lib_ctx,
                                   diag_name=name)
    else:
        refined_2d = remapped

    # 4. FETCH MASK
    valid_mask = masks_2d.get(source_key)
    if valid_mask is not None and valid_mask.ndim != 2:
        # Catch errors in the mask generation pipeline
        raise ValueError(
            f"UPSTREAM CONTRACT VIOLATION: Mask for '{source_key}' is {valid_mask.shape}. "
            f"Expected strictly 2D (H,W).")

    # 5. Gating
    default_val = float(params.get("default_fill", 0.0))

    # 6. Linear Interpolation
    result_2d = lerp(default_val, refined_2d, valid_mask)

    return result_2d


def _protected_shaping_normalized(
        val: np.ndarray,
        valid_mask: np.ndarray,
        params: dict,
        name: str,
        op: str,
) -> np.ndarray:
    """Apply protected multiplicative shaping to a normalized 0..1 signal."""
    _require_params(
        name,
        op,
        params,
        "low_start",
        "low_end",
        "protect_lows",
        "high_start",
        "high_end",
        "protect_highs",
    )

    val = np.asarray(val, dtype=np.float32).clip(0.0, 1.0)

    gamma = float(params.get("gamma", 1.0))
    _require_positive(name, op, "gamma", gamma)
    if gamma != 1.0:
        val = np.power(val, gamma)

    div_low = max(float(params["low_end"]) - float(params["low_start"]), 1e-6)
    t_low = (val - float(params["low_start"])) / div_low
    t_low.clip(0.0, 1.0, out=t_low)
    w_low = (1.0 - t_low) * float(params["protect_lows"])

    div_high = max(float(params["high_end"]) - float(params["high_start"]), 1e-6)
    t_high = (val - float(params["high_start"])) / div_high
    t_high.clip(0.0, 1.0, out=t_high)
    w_high = t_high * float(params["protect_highs"])

    m_protected = val + np.maximum(w_low, w_high) * (1.0 - val)

    strength = float(params.get("strength", 1.0))
    _require_nonnegative(name, op, "strength", strength)
    m_final = 1.0 + strength * (m_protected - 1.0)

    valid_mask = np.squeeze(np.asarray(valid_mask, dtype=np.float32))
    shaded = 1.0 + valid_mask * (m_final - 1.0)

    # Guarantee the minimum brightness of this shading factor. Unlike
    # protect_lows, this is a hard floor over the entire tonal range.
    min_brightness = float(params.get("min_brightness", 0.0))
    _require_unit_interval(name, op, "min_brightness", min_brightness)
    return np.maximum(shaded, min_brightness)


def _shadow_merge(
        primary: np.ndarray,
        secondary: np.ndarray,
        secondary_strength: float,
) -> np.ndarray:
    """Merge neutral-at-1 attenuation fields without double-counting shadow.

    ``primary`` is preserved as the baseline. ``secondary`` may only add the
    portion of its shadow that is stronger than the primary shadow.

    At strength 0 the result is exactly ``primary``.
    At strength 1 the result is ``minimum(primary, secondary)``.
    """
    extra_shadow = np.maximum(primary - secondary, 0.0)
    return primary - secondary_strength * extra_shadow


def _slope_transition(
        slope: np.ndarray,
        *,
        slope_median_px: int,
        slope_blur_px: float,
        slope_start_deg: float,
        slope_full_deg: float,
) -> np.ndarray:
    """Map terrain slope to a gradual steep-terrain coverage factor.

    Gentle slopes receive zero coverage, steep slopes receive full coverage,
    and intermediate slopes transition smoothly. Snow and cliff operations
    can interpret this factor independently.

    Args:
        slope: Two-dimensional slope raster in degrees, as float32.
        slope_median_px: Median filter window in pixels. Zero or one disables
            filtering; even sizes greater than one round up to odd sizes.
        slope_blur_px: Gaussian smoothing of slope in pixels after median
            filtering. Zero disables smoothing.
        slope_start_deg: Angle where steep-terrain coverage begins.
        slope_full_deg: Angle where coverage reaches one. Must exceed
            slope_start_deg.

    Returns:
        np.ndarray: Steep-terrain coverage in the range 0..1 for finite inputs.

    Technical:
        Callers validate source shape, parameter ranges and source validity.
        Filters use nearest-edge extension, followed by a clipped smoothstep.
        The input slope raster is not modified.
    """
    if slope_median_px > 1 and slope_median_px % 2 == 0:
        # Median kernels should have a center pixel.
        slope_median_px += 1

    filtered_slope = slope
    if slope_median_px > 1:
        filtered_slope = ndimage.median_filter(
            filtered_slope, size=slope_median_px, mode="nearest",
        )
    if slope_blur_px > 0.0:
        filtered_slope = ndimage.gaussian_filter(
            filtered_slope.astype(np.float32, copy=False),
            sigma=slope_blur_px, mode="nearest",
        )

    steepness = (
        (filtered_slope - slope_start_deg)
        / (slope_full_deg - slope_start_deg)
    ).clip(0.0, 1.0)
    return steepness * steepness * (3.0 - 2.0 * steepness)


# -----------------------------------------------------------------------------
# Factor Library
# -----------------------------------------------------------------------------
class FactorLibrary:
    """Create raster factors that control how geographic features appear on a map.

    A factor is a spatial signal derived from elevation, slope, thematic classes,
    noise, or other rasters. Factors can determine where a surface appears, how
    strongly it blends, or how terrain is shaded. Some factors represent physical
    measurements; others are normalized masks ranging from zero to one.

    Choose an operation based on the desired effect: map a source to a
    continuous mask, select categories, shape hillshade, create natural variation,
    or control snow and other geographic transitions.

    Technical:
        Operations normally return tile-local two-dimensional arrays. The
        ``factor_op`` decorator adds a singleton channel dimension for the
        rendering engine's ``(H, W, 1)`` storage contract."""
    @staticmethod
    @factor_op("mapped_signal")
    def mapped_signal(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Convert a source raster into a factor that controls a map effect.

        Set the source values that correspond to zero and full influence. For example,
        map an elevation interval into a gradual color or opacity transition. A narrow
        range creates a sharp boundary; a wider range makes the transition smoother.
        Optional refinement can soften, contrast, or irregularize the result.

        Configuration:
            zero_at:
                Source value mapped to zero influence. Use the source raster's
                units (such as meters or degrees). Set below ``full_at`` to
                define the start of the transition.

            full_at:
                Source value mapped to full influence (one). Together with
                ``zero_at``, sets transition width; a wider interval creates a
                gentler change.

            gamma:
                Power-curve shaping of the normalized source signal. Defaults
                to 1 (linear). Values above 1 delay the transition toward full
                influence; values between 0 and 1 accelerate it. Must be a
                finite positive number. Applied before optional refinement and
                NoData masking.

            band:
                Band number for a multiband source, starting at 1. Defaults to
                1; ignored for single-band rasters.

            blur_px:
                Gaussian smoothing scale in pixels during optional refinement.
                Zero disables smoothing. Higher values soften edges but can
                erase narrow features.

            noise_id:
                Noise profile used for optional irregularity. Choose a pattern
                whose scale matches the mapped feature; it has no effect unless
                refinement and noise are enabled.

            coverage_reduction:
                Baseline fraction of coverage removed, from zero to one.
                Independent of noise amplitude. Specify explicitly whenever
                noise_strength is configured.

            noise_strength:
                Nonnegative multiplier of signed noise. Zero disables variation
                without changing baseline reduction. For normalized noise, one
                gives standard deviation 0.1 at full coverage before shaping.

            noise_atten_power:
                Attenuates both coverage reduction and noise variation toward
                weak signals. Zero applies equal relative modulation.

            contrast:
                Contrast of the refined mask. One is neutral; higher values
                sharpen differences and lower values soften them.

            strength:
                Overall multiplier for the refined signal. One is neutral; lower
                values weaken the effect and values above one may saturate it.

            preserve_zero:
                Keep areas with originally zero influence at zero after
                refinement. Use when an effect must not extend beyond its
                original boundary.

            default_fill:
                Normalized factor value used for missing source pixels. Defaults
                to zero; choose a value appropriate to the meaning of NoData.

        Technical:
            Uses ``normalize_step`` for mapping and applies an optional gamma
            power curve, then optionally applies ``refine_signal`` when the
            global ``refine_signal`` switch is enabled. Source validity
            interpolates the result with ``default_fill``.

        Args:
            data_2d: Source raster arrays indexed by source name.
            masks_2d: Source validity masks indexed by source name.
            name: Identifier of the factor being evaluated.
            lib_ctx: Rendering context containing ``spec.sources``,
                ``spec.params``, and operation-specific services.

        Returns:
            Two-dimensional factor array for the current tile."""
        source_key = next(iter(lib_ctx.spec.sources))
        return _mapped_signal(data_2d, masks_2d, name, lib_ctx, source_key)
    @staticmethod
    @factor_op("density")
    def density(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Convert prepared  density into continuous clustered  opacity.

        Configuration:
            zero_at: Source value representing no  influence.
            full_at: Source value representing full  influence;
                must exceed ``zero_at``.
            noise_id: Percentile-calibrated multiscale noise profile. Its
                sigmas and weights control cluster size and spatial complexity.
            cluster_sharpness: Opacity ramp slope in the range 0..100. Zero
                preserves continuous factor with no  redistribution.
                One introduces continuous local variation; larger values make
                cluster edges narrower. Try five as a starting point. The
                expected opacity for uniform percentile noise stays equal to
                normalized  density, independently of sharpness.

        Technical:
            This operation
            samples one prepared noise field and uses a density-calibrated
            continuous opacity ramp without spatial filtering.  Exact
            zero/full density and invalid source pixels remain protected.

        Args:
            data_2d: Source raster arrays indexed by source name.
            masks_2d: Source validity masks indexed by source name.
            name: Factor identifier.
            lib_ctx: Factor context containing spec, noise providers and window.

        Returns:
            Two-dimensional Float32 opacity in [0, 1].

        Raises:
            JobError: If configuration or required resources are invalid.
            ValueError: If input arrays violate the spatial contract.
        """
        op = "density"
        params = lib_ctx.spec.params
        keys = ("zero_at", "full_at", "noise_id", "cluster_sharpness")
        _require_params(name, op, params, *keys)
        unexpected = sorted(set(params) - set(keys))
        if unexpected:
            raise JobError(f"Factor '{name}' ({op}) has unsupported parameters: {unexpected}.")
        _require_sources(name, op, lib_ctx.spec.sources)
        if len(lib_ctx.spec.sources) != 1:
            raise JobError(f"Factor '{name}' ({op}) requires exactly one source.")
        source = lib_ctx.spec.sources[0]
        raw = data_2d.get(source)
        if raw is None:
            raise JobError(f"Factor '{name}' ({op}) missing source '{source}'.")
        if raw.ndim != 2:
            raise ValueError(f"Density source '{source}' must be two-dimensional.")
        try:
            zero, full, sharpness = (float(params[key]) for key in
                                     ("zero_at", "full_at", "cluster_sharpness"))
        except (TypeError, ValueError, OverflowError) as exc:
            raise JobError(f"Factor '{name}' ({op}) requires numeric parameters.") from exc
        if not np.isfinite([zero, full, sharpness]).all() or full <= zero:
            raise JobError(f"Factor '{name}' ({op}) requires finite parameters and full_at > zero_at.")
        if not 0.0 <= sharpness <= _MAX_CLUSTER_SHARPNESS:
            raise JobError(f"Factor '{name}' ({op}) cluster_sharpness must be in "
                           f"0..{_MAX_CLUSTER_SHARPNESS:g}.")
        noise_id = params["noise_id"]
        if not isinstance(noise_id, str) or not noise_id:
            raise JobError(f"Factor '{name}' ({op}) noise_id must be a non-empty string.")
        provider = lib_ctx.noises.get(noise_id)
        if provider is None:
            raise JobError(f"Factor '{name}' ({op}) missing noise profile '{noise_id}'.")

        valid = masks_2d.get(source)
        if valid is None or valid.shape != raw.shape:
            raise ValueError(f"Density source '{source}' requires an aligned validity mask.")
        valid = (valid > 0) & np.isfinite(raw)
        density = np.where(valid, np.clip((raw.astype(np.float32, copy=False) - zero) / (full - zero),
                                          0.0, 1.0), 0.0).astype(np.float32, copy=False)
        if sharpness == 0.0 or not np.any((density > 0.0) & (density < 1.0)):
            return density
        try:
            noise = provider.density_noise(lib_ctx.window)
        except ValueError as exc:
            raise JobError(f"Factor '{name}' ({op}): {exc}") from exc
        if noise.shape != density.shape:
            raise ValueError(f"Density noise shape {noise.shape} does not match {density.shape}.")
        return _density_cluster_opacity(density, noise, sharpness)


    @staticmethod
    @factor_op("raw_source")
    def raw_source(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Expose a source raster directly as a named factor without remapping it.

        Use this when later operations need the original measurement values, such as
        elevation in meters for a color ramp or slope in degrees for a calculation.
        Unlike a normalized mask, the values retain the source raster's units.

        Technical:
            Uses the first configured source and squeezes singleton dimensions
            before the factor decorator adds the standard storage dimension. The
            raw source is not rescaled or modified.

            The factor is a stable logical alias for a source raster. It also provides
            a dimensional boundary: singleton source dimensions are squeezed before
            the standard factor wrapper restores the last channel dimension. Consumers
            can reference factor names without knowing how the source pool is stored."""
        
        
        # 1.  Lookup
        # We use the explicit source name provided in the factor's 'sources' list
        _require_sources(name, "raw_source", lib_ctx.spec.sources)

        drv_key = list(lib_ctx.spec.sources)[0]

        # 2. Extract Data
        # Use np.squeeze to ensure we fulfill the 2D Firewall contract
        raw_data = data_2d.get(drv_key)

        if raw_data is None:
            raise JobError(
                f"Factor '{name}' (raw_source) requires source '{drv_key}', "
                "but it is unavailable."
            )

        # 3. Direct Return (Identity Math)
        return np.squeeze(raw_data)

    @staticmethod
    @factor_op("theme_composite")
    def theme_composite(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Refine categorical boundaries while keeping their original category IDs.

        Each category can have a different boundary character: crisp glaciers,
        irregular rocky areas, or softly changing vegetation regions. Category masks
        are refined separately so adjacent classes need not have identical edges.
        Where influences overlap, the strongest category influence determines the
        final mask strength.

        Technical:
            Builds category-specific masks and computes a maximum of their
            refined influence fields, gated by the source validity mask. Despite
            the operation name, the returned factor is an influence raster, not
            a raster of resolved category IDs."""
        # 1. Identify the input theme raster (e.g., categorical landcover)
        _require_sources(name, "theme_composite", lib_ctx.spec.sources)
        drv_key = list(lib_ctx.spec.sources)[0]
        theme_ids = data_2d.get(drv_key)
        if theme_ids is None:
            raise JobError(
                f"Factor '{name}' (theme_composite) requires source '{drv_key}', "
                "but it is unavailable."
            )

        # 2. Extract only the IDs present in this tile to avoid processing empty categories
        tile_ctx = lib_ctx.themes.build_tile_context(theme_ids, window=lib_ctx.window)

        # 3. Initialize an alpha 'Canvas' for competitive strength.
        # The category resolver reports each unexpected omission with tile location.
        # An all-background or explicitly disabled tile is valid and stays neutral.
        composite_alpha = np.zeros(lib_ctx.target_shape, dtype=np.float32)

        for spec in tile_ctx.active_specs:
            # 4. Extract a raw binary mask (0 or 1) for this specific theme ID
            binary_mask = tile_ctx.masks_by_id[spec.theme_id]
            if not np.any(binary_mask):
                continue

            # 5. INDEPENDENT REFINEMENT:
            # refine_signal() applies the category-specific 'blur_px' and 'noise_strength'
            cat_alpha = refine_signal(mask=binary_mask, params=spec, ctx=lib_ctx)

            # 6. COMPETITIVE COMBINATION (Max-Alpha):
            # When we blur independent masks, they will inevitably overlap.
            # Using np.maximum ensures that at any given pixel, the category
            # with the strongest signal 'wins'.
            #
            # This  ensures a clean, non-additive transition between
            # smoothed categories.
            composite_alpha = np.maximum(composite_alpha, cat_alpha)

        # 7. Apply the master validity mask (NoData gating) and return
        # np.squeeze ensures the mask matches the 2D shape of the composite.
        return composite_alpha * np.squeeze(masks_2d[drv_key])

    @staticmethod
    @factor_op("protected_shaping")
    def protected_shaping(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Apply grayscale terrain shading while preserving detail in very dark and bright areas.

        Use this for hillshade that adds relief without burying shadow detail or
        flattening pale terrain colors. Gamma adjusts midtones, low/high protection
        limits excessive darkening, and strength controls the overall effect. A factor
        value of one is neutral; lower values darken the underlying map.

        Configuration:
            input_scale:
                Divisor converting grayscale input to 0–1. Use 255 for 8-bit
                hillshade (default). Match the source encoding rather than
                tuning it for artistic strength.

            gamma:
                Midtone shaping: 1 is neutral; values above 1 darken
                intermediate shading and below 1 lighten it. Must be positive.

            low_start:
                Dark-tone level receiving full shadow protection. A starting
                value of 0 focuses protection on the deepest shadows.

            low_end:
                Level where shadow protection ends. Try 0.2 with
                ``low_start=0``; larger values protect more midtones.

            high_start:
                Bright-tone level where highlight protection begins. Around 0.8
                confines the effect mostly to highlights.

            high_end:
                Level where highlight protection reaches full strength. Around
                1.0 works with ``high_start=0.8``.

            protect_lows:
                Lift deep shadows along a tonal ramp, tapering to zero by
                ``low_end``. This is not a guaranteed minimum brightness.

            min_brightness:
                Hard minimum shading multiplier in the range 0–1. For example,
                0.5 ensures this factor retains at least 50% of each underlying
                color channel. Defaults to 0 (no floor). Other render factors
                may still darken the final composite.

            protect_highs:
                Reduce shading in bright tones to preserve pale terrain colors.
                Zero disables protection; excessive values flatten relief.

            strength:
                Overall terrain-darkening strength. Zero disables darkening; one
                applies the shaped signal at full strength.

        Technical:
            The source is divided by ``input_scale`` and clipped to 0–1.
            ``_protected_shaping_normalized`` applies gamma, tonal protection,
            and strength; a source validity mask blends invalid areas toward
            neutral one, then ``min_brightness`` enforces a hard factor floor.

        Args:
            data_2d: Source raster arrays indexed by source name.
            masks_2d: Source validity masks indexed by source name.
            name: Identifier of the factor being evaluated.
            lib_ctx: Rendering context containing ``spec.sources``,
                ``spec.params``, and operation-specific services.

        Returns:
            Two-dimensional factor array for the current tile."""
        params = lib_ctx.spec.params
        _require_sources(name, "protected_shaping", lib_ctx.spec.sources)

        source_key = next(iter(lib_ctx.spec.sources))
        raw_signal = data_2d.get(source_key)

        if raw_signal is None:
            raise JobError(
                f"Factor '{name}' (protected_shaping) requires source '{source_key}', "
                "but it is unavailable."
            )

        input_scale = float(params.get("input_scale", 255.0))
        _require_positive(name, "protected_shaping", "input_scale", input_scale)

        normalized = (
            np.asarray(raw_signal, dtype=np.float32) / input_scale
        ).clip(0.0, 1.0)

        valid_mask = masks_2d.get(source_key)
        if valid_mask is None:
            valid_mask = np.ones(normalized.shape, dtype=np.float32)

        return _protected_shaping_normalized(
            normalized,
            valid_mask,
            params,
            name,
            "protected_shaping",
        )

    @staticmethod
    @factor_op("terrain_shading")
    def terrain_shading(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Combine detail and broad hillshades into a bounded darkening factor.

        Each source independently contributes shadow attenuation. The selected
        blend mode combines the two adjusted illumination fields. Gamma shapes
        the combined field, then an optional shadow floor continuously lifts
        deep shadows. Use ``protected_multiply`` during compositing to protect
        dark surfaces.

        Configuration:
            s1_strength:
                Source 1 influence in [0, 1]. Zero disables source 1 shading;
                one uses its full source attenuation.
            s2_strength:
                Source 2 influence in [0, 1]. Zero disables source 2 shading;
                one uses its full source attenuation.
            gamma:
                Power exponent in [0.1, 6]. One preserves combined illumination;
                lower values lighten midtones and higher values darken them.
                Zero and full illumination remain unchanged by gamma alone.
            shadow_floor:
                Continuous tonal remapping in [0, 1], default 0. Zero
                preserves the gamma-shaped signal; one disables shading.
                Higher values lift deep shadows without hard clipping,
                retaining full illumination at one. Combine with higher gamma
                to darken lighter shadows. This is relative illumination, not
                absolute RGB brightness.
            blend_mode:
                ``darken`` selects the darker adjusted source per pixel;
                ``multiply`` allows attenuation from both sources to accumulate.
            input_scale:
                Encoding divisor for both sources, default 255 for uint8
                hillshades. Not an artistic strength control.

        Technical:
            The input rasters encode neutral illumination as 1 after scaling.
            Invalid source pixels contribute neutral illumination, never zero.
            Gamma is the sole power exponent. The resulting signal is remapped
            as ``shadow_floor + (1 - shadow_floor) * combined ** gamma``.
            No hard factor clipping, fixed exponent or histogram normalization
            is applied. Absolute output brightness protection is separate.

        Args:
            data_2d: Raster arrays indexed by configured source name.
            masks_2d: Optional source-validity masks, 0 for invalid, 1 for valid.
            name: Factor identifier used in diagnostics.
            lib_ctx: Render context with source names and configuration params.

        Returns:
            Two-dimensional float32 shading multiplier in [0, 1].
        """
        op = "terrain_shading"
        params = lib_ctx.spec.params
        sources = list(lib_ctx.spec.sources or [])
        if len(sources) != 2:
            raise JobError(
                f"Factor '{name}' ({op}) requires exactly 2 sources; "
                f"configured {len(sources)}."
            )

        required = ("s1_strength", "s2_strength", "gamma", "blend_mode")
        unexpected = sorted(set(params) - set(required) - {"input_scale", "shadow_floor"})
        if unexpected:
            raise JobError(
                f"Factor '{name}' ({op}) has unsupported parameter(s): "
                f"{', '.join(unexpected)}. Use gamma and shadow_floor for tonal shaping and "
                "protected_multiply for minimum output brightness."
            )
        _require_params(name, op, params, *required)
        try:
            s1_strength, s2_strength, gamma = (
                float(params[key]) for key in ("s1_strength", "s2_strength", "gamma")
            )
            input_scale = float(params.get("input_scale", 255.0))
        except (TypeError, ValueError, OverflowError) as exc:
            raise JobError(f"Factor '{name}' ({op}) requires numeric parameters.") from exc
        raw_floor = params.get("shadow_floor", 0.0)
        if isinstance(raw_floor, (bool, np.bool_)) or not isinstance(
                raw_floor, (int, float, np.integer, np.floating)):
            raise JobError(f"Factor '{name}' ({op}) shadow_floor must be a finite number in 0..1.")
        try:
            shadow_floor = float(raw_floor)
        except (TypeError, ValueError, OverflowError) as exc:
            raise JobError(f"Factor '{name}' ({op}) shadow_floor must be a finite number in 0..1.") from exc
        _require_unit_interval(name, op, "shadow_floor", shadow_floor)
        for key, value in (("s1_strength", s1_strength), ("s2_strength", s2_strength)):
            _require_unit_interval(name, op, key, value)
        if not 0.1 <= gamma <= 6.0:
            raise JobError(f"Factor '{name}' ({op}) gamma must be in 0.1..6; got {gamma}.")
        if not np.isfinite(input_scale):
            raise JobError(f"Factor '{name}' ({op}) input_scale must be finite.")
        _require_positive(name, op, "input_scale", input_scale)

        blend_mode = params["blend_mode"]
        if blend_mode not in {"darken", "multiply"}:
            raise JobError(
                f"Factor '{name}' ({op}) blend_mode must be 'darken' "
                f"or 'multiply'; got {blend_mode!r}."
            )

        adjusted_sources = []
        for source_key, source_strength in zip(
            sources, (s1_strength, s2_strength), strict=True
        ):
            raw = data_2d.get(source_key)
            if raw is None:
                raise JobError(
                    f"Factor '{name}' ({op}) requires source '{source_key}', "
                    "but it is unavailable."
                )
            illumination = np.asarray(raw, dtype=np.float32)
            if illumination.ndim == 3 and illumination.shape[-1] == 1:
                illumination = illumination[..., 0]
            if illumination.ndim != 2:
                raise JobError(
                    f"Factor '{name}' ({op}) source '{source_key}' must be "
                    f"2D, got shape {illumination.shape}."
                )
            illumination = np.clip(illumination / input_scale, 0.0, 1.0)
            validity = masks_2d.get(source_key)
            if validity is not None:
                validity = np.asarray(validity, dtype=np.float32)
                if validity.ndim == 3 and validity.shape[-1] == 1:
                    validity = validity[..., 0]
                if validity.shape != illumination.shape:
                    raise JobError(
                        f"Factor '{name}' ({op}) validity mask for "
                        f"'{source_key}' has shape {validity.shape}; "
                        f"expected {illumination.shape}."
                    )
                # Invalid pixels are neutral, not black, for either source.
                illumination = np.where(
                    validity <= 0.0, 1.0,
                    1.0 + np.clip(validity, 0.0, 1.0) * (illumination - 1.0),
                )

            adjusted_sources.append(
                np.ones_like(illumination) if source_strength == 0.0
                else 1.0 - source_strength * (1.0 - illumination)
            )

        detail, broad = adjusted_sources
        if detail.shape != broad.shape:
            raise JobError(
                f"Factor '{name}' ({op}) source shapes differ: "
                f"{detail.shape} versus {broad.shape}."
            )

        combined = (
            np.minimum(detail, broad)
            if blend_mode == "darken" else detail * broad
        )
        result = np.power(combined, gamma, out=combined)
        if shadow_floor == 1.0:
            result.fill(1.0)
        elif shadow_floor != 0.0:
            result *= 1.0 - shadow_floor
            result += shadow_floor
        return result

    @staticmethod
    @factor_op("noise_overlay")
    def noise_overlay(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Add irregular, natural-looking tonal variation to a rendered map.

        Use an existing noise profile to break up flat terrain or surface colors with
        a spatially varying darkening factor. Choose a mask factor to confine the
        texture to particular regions, then adjust its scale and intensity. A value
        of one leaves the underlying image unchanged.

        Configuration:
            mask_factor:
                Optional factor restricting where the texture appears. Zero
                blocks the overlay; one allows it. If omitted, noise covers the
                map.

            scale:
                Overrides the noise sampling scale (default 3). Changes the
                apparent spatial pattern, not its tonal strength.

            intensity:
                Strength of the noise-based shading (default 0.2). Zero produces
                no effect; larger values make mottling more pronounced.

        Technical:
            The noise profile comes from ``spec.noise_id``. The multiplier is
            ``1 - intensity + noise * intensity``; it is interpolated with
            neutral one through ``mask_factor``. An unknown mask-factor name
            currently falls back to an all-ones mask.

        Args:
            data_2d: Source raster arrays indexed by source name.
            masks_2d: Source validity masks indexed by source name.
            name: Identifier of the factor being evaluated.
            lib_ctx: Rendering context containing ``spec.sources``,
                ``spec.params``, and operation-specific services.

        Returns:
            Two-dimensional factor array for the current tile."""
        params = lib_ctx.spec.params

        # Use the noise profile defined in the spec (e.g., "water")
        noise_id = lib_ctx.spec.noise_id
        if not noise_id:
            raise JobError(f"Factor '{name}' (noise_overlay) requires a noise id.")

        noise_provider = lib_ctx.noises.get(noise_id)
        if noise_provider is None:
            raise JobError(
                f"Factor '{name}' (noise_overlay) references unknown noise id '{noise_id}'."
            )

        mask_key = params.get("mask_factor")
        mask = lib_ctx.factors.get(mask_key, 1.0) if mask_key else 1.0

        scale = float(params.get("scale", 3.0))
        noise = np.squeeze(noise_provider.window_noise(lib_ctx.window, scale_override=scale))

        # Pattern: 1.0 is neutral for multiply. Noise pushes it up or down.
        intensity = float(params.get("intensity", 0.2))
        shading = (1.0 - intensity) + (noise * intensity)

        # Blend shading only where the mask exists
        return 1.0 + mask * (shading - 1.0)

    @staticmethod
    @factor_op("specular_highlights")
    def specular_highlights(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Create scattered highlight patches using a procedural noise pattern.

        Use this to suggest subtle reflective or glistening areas rather than uniform
        brightness. The noise profile controls patch arrangement; scale changes the
        pattern, while floor and sensitivity control which patches become visible.
        An optional mask restricts highlights to selected geographic regions.

        Configuration:
            mask_factor:
                Optional factor limiting highlights to selected areas. Zero
                blocks the effect; one permits it; omission permits highlights
                everywhere.

            scale:
                Sampling scale of the highlight noise (default 6). Changes the
                size and distribution of bright patches.

            floor:
                Noise offset controlling how many patches contribute highlights
                (default 0.4). Higher values reveal more patches; lower values
                restrict them.

            sensitivity:
                Controls highlight selectivity (default 2). Higher values retain
                more medium-strength highlights; lower values concentrate on the
                brightest patches.

        Technical:
            Uses ``spec.noise_id`` and computes ``clip(noise + floor - 0.5, 0,
            1) ** (10 / max(sensitivity, 0.1))``. An unknown mask-factor name
            currently falls back to an all-ones mask.

        Args:
            data_2d: Source raster arrays indexed by source name.
            masks_2d: Source validity masks indexed by source name.
            name: Identifier of the factor being evaluated.
            lib_ctx: Rendering context containing ``spec.sources``,
                ``spec.params``, and operation-specific services.

        Returns:
            Two-dimensional factor array for the current tile."""
        params = lib_ctx.spec.params
        noise_id = lib_ctx.spec.noise_id
        if not noise_id:
            raise JobError(f"Factor '{name}' (specular_highlights) requires a noise id.")

        noise_provider = lib_ctx.noises.get(noise_id)
        if noise_provider is None:
            raise JobError(
                f"Factor '{name}' (specular_highlights) references unknown noise id '{noise_id}'."
            )

        mask_key = params.get("mask_factor")
        mask = lib_ctx.factors.get(mask_key, 1.0) if mask_key else 1.0

        scale = float(params.get("scale", 6.0))
        floor = float(params.get("floor", 0.4))
        sensitivity = float(params.get("sensitivity", 2.0))

        noise = np.squeeze(noise_provider.window_noise(lib_ctx.window, scale_override=scale))

        # Math: Subtract floor, clip, then apply aggressive power curve
        n = (noise + (floor - 0.5)).clip(0, 1)
        res = np.power(n, 10.0 / max(sensitivity, 0.1))

        return res * mask

    @staticmethod
    @factor_op("proximity_power")
    def proximity_power(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Create a graded mask based on distance from a feature boundary.

        Use proximity for shoreline fades, edge treatments, and other effects that
        change with distance. Set the distance at which influence becomes complete,
        then adjust sensitivity to concentrate the effect toward the boundary or
        farther inside. Optional smoothing reduces abrupt artifacts in distance rasters.

        Configuration:
            blur_sigma:
                Gaussian blur applied to source distances, in pixels, before
                shaping. Zero disables smoothing; large values may erase narrow
                features.

            max_range_px:
                Distance at which the factor reaches full influence. Smaller
                values create a narrow edge effect; larger values broaden it.
                Uses source distance units.

            sensitivity:
                Curve shaping: 1 is linear; above 1 strengthens influence near
                the boundary; below 1 emphasizes farther-interior areas.

            mask_factor:
                Optional factor restricting the final proximity effect to
                selected regions. Zero suppresses it; one permits it.

        Technical:
            The source distance field is optionally blurred, divided by
            ``max_range_px``, clipped to 0–1, then raised to ``1 / sensitivity``
            when sensitivity differs from one. An optional factor multiplies the
            output.

        Args:
            data_2d: Source raster arrays indexed by source name.
            masks_2d: Source validity masks indexed by source name.
            name: Identifier of the factor being evaluated.
            lib_ctx: Rendering context containing ``spec.sources``,
                ``spec.params``, and operation-specific services.

        Returns:
            Two-dimensional factor array for the current tile."""
        params = lib_ctx.spec.params
        _require_sources(name, "proximity_power", lib_ctx.spec.sources)
        _require_params(name, "proximity_power", params, "max_range_px")

        source_key = next(iter(lib_ctx.spec.sources))
        prox_data = data_2d.get(source_key)

        if prox_data is None:
            raise JobError(
                f"Factor '{name}' (proximity_power) requires source '{source_key}', "
                "but it is unavailable."
            )

        # 1. KILL THE RIDGE LINE (The "Medial Axis" fix)
        # Blurring the distance field rounds off the sharp 'meeting point'
        # in the middle of the  body.
        blur = float(params.get("blur_sigma", 0.0))
        _require_nonnegative(name, "proximity_power", "blur_sigma", blur)
        if blur > 0:
            # We work on a copy to avoid mutating the raw source for other factors
            prox_data = ndimage.gaussian_filter(prox_data.astype(np.float32), sigma=blur)

        # 2. DISTANCE NORMALIZATION
        # max_range_px: At what distance from edge do we reach max (1.0)?
        max_d = float(params["max_range_px"])
        _require_positive(name, "proximity_power", "max_range_px", max_d)
        res = (prox_data / max_d).clip(0.0, 1.0)

        # 3.  BOOST (Non-linear Shaping)
        # sensitivity > 1.0 makes small proximity values  much stronger.
        sensitivity = float(params.get("sensitivity", 1.0))
        if sensitivity != 1.0:
            # We use 1/sens so that higher numbers 'pull' the curve toward 1.0 faster
            res = np.power(res, 1.0 / max(sensitivity, 0.01))

        # 4. FINAL MASKING
        mask_key = params.get("mask_factor")
        mask = lib_ctx.factors.get(mask_key, 1.0) if mask_key else 1.0

        return np.squeeze(res * mask)

    @staticmethod
    @factor_op("edge_fade")
    def edge_fade(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Fade a selected thematic category inward from its boundary.

        Use this to soften the visual edge of features such as lakes, vegetation, or
        geologic units while keeping the effect inside the selected category. The
        proximity raster sets the distance; ramp width controls how far the fade
        extends, and sensitivity changes how quickly opacity rises.

        Configuration:
            label:
                Name of the thematic category to fade. Defaults to the factor
                name; must match a category in the active theme.

            ramp_width:
                Distance from the boundary at which opacity becomes full. Small
                values make a narrow fade; large values make a broader
                transition.

            sensitivity:
                Opacity curve: 1 is linear; above 1 becomes opaque more quickly,
                while below 1 retains a softer fade.

        Technical:
            The implementation uses its first configured source as both the
            distance field and category-ID raster. The category mask gates the
            normalized and shaped distance ramp; verify the supplied raster
            matches both assumptions.

        Args:
            data_2d: Source raster arrays indexed by source name.
            masks_2d: Source validity masks indexed by source name.
            name: Identifier of the factor being evaluated.
            lib_ctx: Rendering context containing ``spec.sources``,
                ``spec.params``, and operation-specific services.

        Returns:
            Two-dimensional factor array for the current tile."""
        params = lib_ctx.spec.params
        _require_sources(name, "edge_fade", lib_ctx.spec.sources)
        _require_params(name, "edge_fade", params, "ramp_width")

        # Use the primary source from the spec
        source_key = next(iter(lib_ctx.spec.sources))
        prox_data = data_2d.get(source_key)
        theme_ids = data_2d.get(source_key)

        # 1. Fetch Sources from data dictionary
        # Proximity represents distance (in meters or pixels) from a feature boundary
        if prox_data is None or theme_ids is None:
            raise JobError(
                f"Factor '{name}' (edge_fade) requires source '{source_key}', "
                "but it is unavailable."
            )

        # 2. Identify the target category from Config
        # Allows this function to work for named category
        target_label = params.get("label", name)
        target_id = lib_ctx.themes.name_to_id.get(target_label.lower())

        if target_id is None:
            raise JobError(
                f"Factor '{name}' (edge_fade) references unknown theme label "
                f"'{target_label}'."
            )

        # 3. Create the binary gate (Where is this feature?)
        binary_mask = (theme_ids == target_id).astype("float32")

        # 4. Calculate the Alpha Ramp
        # ramp_width: The distance over which the feature goes from 0% to 100% opaque.
        ramp_width = float(params["ramp_width"])
        _require_positive(name, "edge_fade", "ramp_width", ramp_width)
        alpha = np.clip(prox_data / ramp_width, 0.0, 1.0)

        # 5. Apply Non-linear Shaping (Power Curve)
        # Allows for 'smooth' vs 'hard' transitions
        sensitivity = float(params.get("sensitivity", 1.0))
        if sensitivity != 1.0:
            alpha = np.power(alpha, 1.0 / max(sensitivity, 0.01))

        # Mask the alpha so it only exists inside the categorical boundary
        return alpha * binary_mask

    @staticmethod
    @factor_op("categorical_mask")
    def categorical_mask(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        # Pull the label from the config for THIS factor (e.g., params['label'] = "water")
        """Select one geographic category as a binary mask.

        Use this to confine rendering effects to water, vegetation, rock, or another
        named category in a theme raster. Matching pixels have a value of one and all
        other pixels zero. This produces hard category boundaries; use a separate
        operation when soft transitions are needed.

        Configuration:
            label:
                Thematic category to select, such as ``water``. Matching pixels
                become one and all others zero. Defaults to the factor name.

        Technical:
            The category name is mapped to a numeric ID using the theme lookup.
            The operation compares the first configured source against that ID.

        Args:
            data_2d: Source raster arrays indexed by source name.
            masks_2d: Source validity masks indexed by source name.
            name: Identifier of the factor being evaluated.
            lib_ctx: Rendering context containing ``spec.sources``,
                ``spec.params``, and operation-specific services.

        Returns:
            Two-dimensional factor array for the current tile."""
        params = lib_ctx.spec.params
        target_label = params.get("label", name)
        _require_sources(name, "categorical_mask", lib_ctx.spec.sources)
        drv_key = list(lib_ctx.spec.sources)[0]

        theme_ids = data_2d.get(drv_key)
        if theme_ids is None:
            raise JobError(
                f"Factor '{name}' (categorical_mask) requires source '{drv_key}', "
                "but it is unavailable."
            )

        # Bridge between config logic and QML IDs
        target_val = lib_ctx.themes.name_to_id.get(target_label)
        if target_val is None:
            raise JobError(
                f"Factor '{name}' (categorical_mask) references unknown theme label "
                f"'{target_label}'."
            )

        # Logic is  generic for any ID in the theme
        return (theme_ids == target_val).astype("float32")

    @staticmethod
    @factor_op("effective_snow_elevation")
    def effective_snow_elevation(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Adjust terrain elevation to suggest where snow is more likely to persist.

        This factor does not draw snow directly. It modifies elevation so sunny slopes
        behave as if they are lower, sheltered gullies as if they are higher, and very
        steep slopes can receive an additional penalty. Feed the result into a snow
        mask to produce more natural snow distribution than an elevation-only cutoff.
        The output retains the DEM's elevation units.

        Configuration:
            solar_azimuth_deg:
                Aspect direction receiving the strongest sun-exposure penalty,
                in degrees. Default 200 (south-southwest).

            solar_penalty_m:
                Maximum effective-elevation reduction on sun-exposed slopes, in
                meters. Larger values reduce modeled snow persistence. Default
                200.

            gully_scale_px:
                Neighborhood smoothing scale for identifying gullies, in pixels.
                Smaller values detect local details; larger values respond to
                broader depressions. Default 2.

            gully_gain:
                Strength of the elevation bonus assigned to concave terrain.
                Higher values favor snow retention in gullies. Default 1.

            gully_bonus_max_m:
                Maximum effective-elevation increase in concave terrain, in
                meters. Default 150.

            steep_start_deg:
                Slope angle at which optional exposed-slope penalty begins.
                Default 35 degrees.

            steep_full_deg:
                Slope angle at which steep-terrain penalty reaches its maximum.
                Must exceed ``steep_start_deg``. Default 50 degrees.

            steep_penalty_m:
                Maximum effective-elevation reduction on steep faces, in meters.
                Zero disables this penalty (default).

        Technical:
            Solar exposure is estimated from DEM gradients; concavity is
            estimated by comparing the DEM with a Gaussian-smoothed
            neighborhood. Penalties and bonuses are combined in elevation units.
            Slope gradients are computed from array spacing rather than a
            georeferenced pixel-size argument.

        Returns:
            Two-dimensional float32 effective elevation in the same units as
            the DEM.
        """
        op = "effective_snow_elevation"
        params = lib_ctx.spec.params
        sources = list(lib_ctx.spec.sources or [])

        _require_sources(name, op, sources)
        if len(sources) != 1:
            raise JobError(
                f"Factor '{name}' ({op}) requires exactly 1 source; "
                f"configured {len(sources)}."
            )

        source_key = sources[0]
        dem_raw = data_2d.get(source_key)
        if dem_raw is None:
            raise JobError(
                f"Factor '{name}' ({op}) requires source '{source_key}', "
                "but it is unavailable."
            )

        dem = np.squeeze(np.asarray(dem_raw, dtype=np.float32))
        if dem.ndim != 2:
            raise ValueError(
                f"UPSTREAM CONTRACT VIOLATION: Source '{source_key}' for factor "
                f"'{name}' has shape {dem.shape}; expected strictly 2D (H,W)."
            )

        valid_mask = masks_2d.get(source_key)
        if valid_mask is not None:
            valid_mask = np.squeeze(np.asarray(valid_mask, dtype=np.float32))
            if valid_mask.shape != dem.shape:
                raise ValueError(
                    f"UPSTREAM CONTRACT VIOLATION: Mask for '{source_key}' is "
                    f"{valid_mask.shape}; expected {dem.shape}."
                )

        solar_azimuth_deg = float(params.get("solar_azimuth_deg", 200.0))
        solar_penalty_m = float(params.get("solar_penalty_m", 200.0))
        gully_scale_px = float(params.get("gully_scale_px", 2.0))
        gully_gain = float(params.get("gully_gain", 1.0))
        gully_bonus_max_m = float(params.get("gully_bonus_max_m", 150.0))
        steep_start_deg = float(params.get("steep_start_deg", 35.0))
        steep_full_deg = float(params.get("steep_full_deg", 50.0))
        steep_penalty_m = float(params.get("steep_penalty_m", 0.0))

        _require_nonnegative(name, op, "solar_penalty_m", solar_penalty_m)
        _require_positive(name, op, "gully_scale_px", gully_scale_px)
        _require_nonnegative(name, op, "gully_gain", gully_gain)
        _require_nonnegative(name, op, "gully_bonus_max_m", gully_bonus_max_m)
        _require_nonnegative(name, op, "steep_start_deg", steep_start_deg)
        _require_nonnegative(name, op, "steep_full_deg", steep_full_deg)
        _require_nonnegative(name, op, "steep_penalty_m", steep_penalty_m)

        if steep_full_deg <= steep_start_deg:
            raise JobError(
                f"Factor '{name}' ({op}) requires steep_full_deg > "
                f"steep_start_deg; got {steep_full_deg} <= {steep_start_deg}."
            )

        grad_y, grad_x = np.gradient(dem)
        slope_rad = np.arctan(np.hypot(grad_x, grad_y))
        slope_deg = np.degrees(slope_rad)

        aspect_rad = np.arctan2(grad_x, -grad_y)
        solar_azimuth_rad = np.radians(solar_azimuth_deg)

        solar_exposure = (
            np.sin(slope_rad)
            * np.clip(np.cos(aspect_rad - solar_azimuth_rad), 0.0, 1.0)
        )
        solar_adjustment = solar_exposure * solar_penalty_m

        local_surface = ndimage.gaussian_filter(
            dem,
            sigma=gully_scale_px,
            mode="nearest",
        )
        concavity = np.maximum(local_surface - dem, 0.0)
        gully_adjustment = np.clip(
            concavity * gully_gain,
            0.0,
            gully_bonus_max_m,
        )

        if steep_penalty_m > 0.0:
            steep_t = (
                (slope_deg - steep_start_deg)
                / (steep_full_deg - steep_start_deg)
            ).clip(0.0, 1.0)
            steep_adjustment = steep_t * steep_penalty_m
        else:
            steep_adjustment = 0.0

        effective = (
            dem
            - solar_adjustment
            + gully_adjustment
            - steep_adjustment
        ).astype(np.float32, copy=False)

        if valid_mask is not None:
            effective = np.where(valid_mask > 0.0, effective, dem)

        return effective

    @staticmethod
    @factor_op("snow_mask")
    def snow_mask(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Create natural snow coverage from effective elevation and slope.

        Control where snow begins, how patchy snow becomes continuous snow,
        and how much snow remains on steep terrain. Noise controls spatial
        structure; elevation and coverage parameters control its influence.

        Elevation model (before slope retention)::

            HIGHER ELEVATION
                   ^
            FULL SNOW (where the line fade is complete)
            ------------------------------------ baseline + transition_width_m
                   |  Patchy snow -> full snow
                   |  transition_coverage
                   |  transition_variation
                   |  transition_width_m
            ------------------------------------ baseline (line_elevation_m)
                   |
            Local snowline = baseline +/- signed noise displacement
            Initial appearance: local snowline to local snowline + line_fade_m
            NO SNOW below the local snowline (apart from feathering)
            LOWER ELEVATION

        The local snowline may lie above or below the baseline. The transition
        envelope always starts at the baseline, not at the local snowline.
        The line fade and transition can overlap. Full snow is reached only
        when both have completed, before slope retention. Feathering may soften
        the immediate boundary in image space.

        Tune the line elevation and jitter first, then fade and feather.
        Adjust transition width, coverage, and variation next. Finally adjust
        slope retention to reveal steep rock faces.

        Configuration:
            noise_id:
                Spatial noise pattern for snowline displacement and transition
                variation. Required when either noise effect is active.
            noise_scale:
                Spatial noise scale multiplier; defaults to 1. Changes feature
                size rather than the configured strength.
            line_elevation_m:
                Baseline snowline in effective elevation meters. Higher values
                move the snowline uphill.
            line_jitter_m:
                Signed noise displacement coefficient in meters per unit of
                noise. Zero disables jitter. A noise value of 0.1 displaces the
                line by 10 percent of this setting. Actual displacement depends
                on the current profile statistics; it is not a hard maximum.
            line_fade_m:
                Vertical interval above the local snowline over which the base
                mask rises from zero to one. Zero creates a hard threshold.
            line_feather_px:
                Gaussian boundary smoothing in output pixels. Zero disables
                feathering. Applied before transition variation.
            transition_width_m:
                Vertical extent above the baseline snowline over which coverage
                returns to one. Zero disables transition modulation.
            transition_coverage:
                Baseline opacity multiplier at and below the baseline within
                the transition envelope, from zero to one. Defaults to one.
                It multiplies the base snow mask, not the underlying terrain.
            transition_variation:
                Signed noise multiplier for transition opacity, from zero to
                one. Zero disables variation independently of coverage. Local
                opacity is clipped to zero through one, so extreme settings
                can shift average coverage.
            slope_median_px:
                Median-filter window in pixels for slope cleanup. Defaults to
                3. Zero or one disables it; even sizes round up to odd sizes.
            slope_blur_px:
                Gaussian smoothing of slope after median filtering, in pixels.
                Zero disables smoothing.
            slope_start_deg:
                Slope angle at which snow retention begins to decrease.
            slope_full_deg:
                Slope angle at which minimum retention is reached. Must exceed
                slope_start_deg. Both slope angles must be within 0..90 degrees.
            slope_min_retention:
                Fraction of snow retained on the steepest slopes. Zero exposes
                the terrain; one disables slope-based reduction. Defaults to 0.15.

        Technical:
            Apply signed noise directly to elevation, construct a smoothstep
            line fade, then feather the base mask. Multiply by transition
            coverage interpolated toward one using a baseline-anchored smoothstep
            envelope. Apply slope retention and source validity last.

            Noise production remains unchanged; existing profiles are approximately
            centered but may have residual mean bias. No per-tile normalization is
            performed. Legacy parameter names select the original calculation;
            mixing legacy and redesigned names is rejected.

        Args:
            data_2d: Source arrays indexed by name, ordered effective elevation
                in meters followed by slope in degrees.
            masks_2d: Source validity masks indexed by source name.
            name: Factor identifier for diagnostics.
            lib_ctx: Rendering context containing source names, params and services.

        Returns:
            Two-dimensional snow opacity factor in [0, 1].
        """
        op = "snow_mask"
        configured = lib_ctx.spec.params
        renamed = {
            "line_elevation_m": "snow_start_m",
            "line_fade_m": "elevation_fade_m",
            "line_jitter_m": "snowline_jitter_m",
            "line_feather_px": "edge_feather_px",
            "transition_width_m": "snow_noise_width_m",
            "transition_coverage": "snow_coverage",
            "transition_variation": "snow_noise_strength",
            "slope_start_deg": "steep_start_deg",
            "slope_full_deg": "steep_full_deg",
            "slope_min_retention": "steep_min_retention",
        }
        new_keys = configured.keys() & renamed.keys()
        old_keys = configured.keys() & renamed.values()
        if new_keys and old_keys:
            raise JobError(
                f"Factor '{name}' ({op}) mixes redesigned and legacy snow parameters: "
                f"{sorted(new_keys)} and {sorted(old_keys)}."
            )
        redesigned = bool(new_keys)
        if redesigned:
            _require_params(name, op, configured, "line_elevation_m", "line_fade_m",
                            "slope_start_deg", "slope_full_deg")
            params = {renamed.get(key, key): value for key, value in configured.items()}
            params.setdefault("snow_coverage", 1.0)
            for key, value in configured.items():
                if key != "noise_id" and isinstance(value, (int, float)) and not np.isfinite(value):
                    raise JobError(f"Factor '{name}' ({op}) parameter '{key}' must be finite.")
        else:
            params = configured
        sources = list(lib_ctx.spec.sources or [])

        _require_sources(name, op, sources, count=2)
        if len(sources) != 2:
            raise JobError(
                f"Factor '{name}' ({op}) requires exactly 2 sources; "
                f"configured {len(sources)}."
            )

        _require_params(
            name,
            op,
            params,
            "snow_start_m",
            "elevation_fade_m",
            "steep_start_deg",
            "steep_full_deg",
        )

        elevation_key, slope_key = sources
        elevation_raw = data_2d.get(elevation_key)
        slope_raw = data_2d.get(slope_key)

        if elevation_raw is None:
            raise JobError(
                f"Factor '{name}' ({op}) requires effective-elevation source "
                f"'{elevation_key}', but it is unavailable."
            )

        if slope_raw is None:
            raise JobError(
                f"Factor '{name}' ({op}) requires slope source '{slope_key}', "
                "but it is unavailable."
            )

        elevation = np.squeeze(np.asarray(elevation_raw, dtype=np.float32))
        slope = np.squeeze(np.asarray(slope_raw, dtype=np.float32))

        for source_key, source in (
            (elevation_key, elevation),
            (slope_key, slope),
        ):
            if source.ndim != 2:
                raise ValueError(
                    f"UPSTREAM CONTRACT VIOLATION: Source '{source_key}' for factor "
                    f"'{name}' has shape {source.shape}; expected strictly 2D (H,W)."
                )

            if source.shape != lib_ctx.target_shape:
                raise ValueError(
                    f"UPSTREAM CONTRACT VIOLATION: Source '{source_key}' for factor "
                    f"'{name}' has shape {source.shape}; expected "
                    f"{lib_ctx.target_shape}."
                )

        # ------------------------------------------------------------------
        # Source validity
        # ------------------------------------------------------------------

        valid_mask = np.ones(lib_ctx.target_shape, dtype=np.float32)

        for source_key in sources:
            source_mask = masks_2d.get(source_key)
            if source_mask is None:
                continue

            source_mask = np.squeeze(
                np.asarray(source_mask, dtype=np.float32)
            )

            if source_mask.shape != lib_ctx.target_shape:
                raise ValueError(
                    f"UPSTREAM CONTRACT VIOLATION: Mask for '{source_key}' is "
                    f"{source_mask.shape}; expected {lib_ctx.target_shape}."
                )

            valid_mask *= (source_mask > 0.0).astype(np.float32)

        # ------------------------------------------------------------------
        # Parameters
        # ------------------------------------------------------------------

        snow_start_m = float(params["snow_start_m"])
        elevation_fade_m = float(params["elevation_fade_m"])

        snowline_jitter_m = float(
            params.get("snowline_jitter_m", 0.0)
        )
        snow_noise_width_m = float(
            params.get("snow_noise_width_m", 0.0)
        )
        snow_noise_strength = float(
            params.get("snow_noise_strength", 0.0)
        )
        snow_coverage = (
            float(params["snow_coverage"]) if "snow_coverage" in params else None
        )
        noise_scale = float(
            params.get("noise_scale", 1.0)
        )

        edge_feather_px = float(
            params.get("edge_feather_px", 0.0)
        )

        steep_start_deg = float(params["steep_start_deg"])
        steep_full_deg = float(params["steep_full_deg"])
        steep_min_retention = float(
            params.get("steep_min_retention", 0.15)
        )

        slope_median_px = int(
            params.get("slope_median_px", 3)
        )
        slope_blur_px = float(
            params.get("slope_blur_px", 0.0)
        )

        # ------------------------------------------------------------------
        # Validation
        # ------------------------------------------------------------------

        _require_nonnegative(
            name,
            op,
            "elevation_fade_m",
            elevation_fade_m,
        )
        _require_nonnegative(
            name,
            op,
            "snowline_jitter_m",
            snowline_jitter_m,
        )
        _require_nonnegative(
            name,
            op,
            "snow_noise_width_m",
            snow_noise_width_m,
        )
        _require_unit_interval(
            name,
            op,
            "snow_noise_strength",
            snow_noise_strength,
        )
        if snow_coverage is not None:
            _require_unit_interval(name, op, "snow_coverage", snow_coverage)
        _require_nonnegative(
            name,
            op,
            "edge_feather_px",
            edge_feather_px,
        )
        _require_nonnegative(
            name,
            op,
            "steep_start_deg",
            steep_start_deg,
        )
        _require_nonnegative(
            name,
            op,
            "steep_full_deg",
            steep_full_deg,
        )
        _require_unit_interval(
            name,
            op,
            "steep_min_retention",
            steep_min_retention,
        )
        _require_nonnegative(
            name,
            op,
            "slope_blur_px",
            slope_blur_px,
        )

        if redesigned and (steep_start_deg > 90.0 or steep_full_deg > 90.0):
            raise JobError(f"Factor '{name}' ({op}) slope angles must be in [0, 90].")

        if steep_full_deg <= steep_start_deg:
            raise JobError(
                f"Factor '{name}' ({op}) requires steep_full_deg > "
                f"steep_start_deg; got {steep_full_deg} <= "
                f"{steep_start_deg}."
            )

        if slope_median_px < 0:
            raise JobError(
                f"Factor '{name}' ({op}) parameter 'slope_median_px' "
                f"must be >= 0; got {slope_median_px}."
            )

        # ------------------------------------------------------------------
        # Noise
        #
        # Generate noise once and reuse it for both snowline displacement and
        # broad interior snow modulation.
        # ------------------------------------------------------------------

        noise = None

        uses_noise = (
            snowline_jitter_m > 0.0
            or (
                snow_noise_width_m > 0.0
                and snow_noise_strength > 0.0
            )
        )

        if uses_noise:
            _require_positive(
                name,
                op,
                "noise_scale",
                noise_scale,
            )

            noise_id = (
                getattr(lib_ctx.spec, "noise_id", None)
                or params.get("noise_id")
            )

            if not noise_id or noise_id == "none":
                raise JobError(
                    f"Factor '{name}' ({op}) uses snow noise but has no "
                    "noise_id."
                )

            noise_provider = lib_ctx.noises.get(noise_id)
            if noise_provider is None:
                raise JobError(
                    f"Factor '{name}' ({op}) references unknown noise id "
                    f"'{noise_id}'."
                )

            noise = np.squeeze(
                noise_provider.window_noise(
                    lib_ctx.window,
                    scale_override=noise_scale,
                )
            ).astype(np.float32, copy=False)

            if noise.shape != lib_ctx.target_shape:
                raise ValueError(
                    f"UPSTREAM CONTRACT VIOLATION: Noise '{noise_id}' for "
                    f"factor '{name}' has shape {noise.shape}; expected "
                    f"{lib_ctx.target_shape}."
                )

        # ------------------------------------------------------------------
        # Snowline displacement
        #
        # Jitter changes WHERE the snowline occurs. It is deliberately
        # independent from the width of the noisy interior snow region.
        # ------------------------------------------------------------------

        effective_elevation = elevation

        if noise is not None and snowline_jitter_m > 0.0:
            noise_signed = noise if redesigned else (noise - 0.5) * 2.0

            effective_elevation = (
                elevation
                + noise_signed * snowline_jitter_m
            )

        # ------------------------------------------------------------------
        # Base elevation-derived snow coverage
        # ------------------------------------------------------------------

        if elevation_fade_m > 0.0:
            snow_t = (
                (effective_elevation - snow_start_m)
                / elevation_fade_m
            ).clip(0.0, 1.0)

            # Smoothstep avoids a visibly linear opacity ramp.
            snow = (
                snow_t
                * snow_t
                * (3.0 - 2.0 * snow_t)
            )
        else:
            snow = (
                effective_elevation >= snow_start_m
            ).astype(np.float32)

        # Smooth the base boundary before adding interior texture in the new model.
        if redesigned and edge_feather_px > 0.0:
            snow = ndimage.gaussian_filter(
                snow.astype(np.float32, copy=False), sigma=edge_feather_px, mode="nearest"
            )
            snow.clip(0.0, 1.0, out=snow)

        # ------------------------------------------------------------------
        # Broad snow noise
        #
        # Continue visible noise beyond the ordinary elevation fade. This does
        # not move the snowline farther. It only reduces snow coverage within
        # an elevation band above it, allowing underlying terrain texture to
        # remain visible.
        #
        # The modulation is strongest near the snowline and smoothly fades to
        # zero farther into high-elevation snow.
        # ------------------------------------------------------------------

        # Coverage alone can modulate snow without requesting a noise field.
        if snow_noise_width_m > 0.0 and (
            snow_noise_strength > 0.0
            or (snow_coverage is not None and snow_coverage < 1.0)
        ):
            noise_band_width_m = (
                snow_noise_width_m if redesigned else elevation_fade_m + snow_noise_width_m
            )

            noise_band_t = (
                (elevation - snow_start_m)
                / max(noise_band_width_m, 1e-6)
            ).clip(0.0, 1.0)

            noise_band_t = (
                noise_band_t
                * noise_band_t
                * (3.0 - 2.0 * noise_band_t)
            )

            # 1 near the snowline, gradually falling to 0 as elevation
            # rises beyond the configured noisy snow band.
            noise_envelope = 1.0 - noise_band_t

            if snow_coverage is None:
                # Preserve the original arithmetic for legacy configurations.
                noise_reduction = (1.0 - noise) * snow_noise_strength
            else:
                # Separate baseline coverage from signed spatial variation.
                # Bound the local coverage so modulation only removes snow.
                coverage = snow_coverage
                if snow_noise_strength > 0.0:
                    coverage = np.clip(
                        coverage + noise * snow_noise_strength, 0.0, 1.0
                    )
                noise_reduction = 1.0 - coverage

            snow *= 1.0 - noise_reduction * noise_envelope
            snow.clip(0.0, 1.0, out=snow)

        # ------------------------------------------------------------------
        # Small image-space feather
        #
        # This is only edge cleanup. It is intentionally separate from the
        # elevation-domain fade and broad snow noise.
        # ------------------------------------------------------------------

        if not redesigned and edge_feather_px > 0.0:
            snow = ndimage.gaussian_filter(
                snow.astype(np.float32, copy=False),
                sigma=edge_feather_px,
                mode="nearest",
            )
            snow.clip(0.0, 1.0, out=snow)

        # ------------------------------------------------------------------
        # Steep-terrain snow retention
        # ------------------------------------------------------------------

        steep_t = _slope_transition(
            slope,
            slope_median_px=slope_median_px,
            slope_blur_px=slope_blur_px,
            slope_start_deg=steep_start_deg,
            slope_full_deg=steep_full_deg,
        )

        retention = (
            1.0
            - steep_t * (1.0 - steep_min_retention)
        )

        # ------------------------------------------------------------------
        # Final snow coverage
        # ------------------------------------------------------------------

        result = snow * retention * valid_mask

        return np.squeeze(
            result.astype(np.float32, copy=False)
        )
    @staticmethod
    @factor_op("cliff_mask")
    def cliff_mask(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Identify exposed cliff faces from terrain slope.

        Use a rock surface to color steep terrain independently of coarse
        land-cover classifications. Gentle slopes remain unchanged; steep
        slopes receive the configured maximum rock coverage.

        Configuration:
            slope_median_px:
                Median-filter window in pixels. Defaults to 3. Zero or one
                disables filtering; even sizes round up to odd sizes.
            slope_blur_px:
                Gaussian smoothing of slope after median filtering, in pixels.
                Zero disables smoothing (default).
            slope_start_deg:
                Slope angle at which cliff coverage begins to increase.
            slope_full_deg:
                Slope angle at which maximum coverage is reached. Must exceed
                slope_start_deg. Both angles must be within 0..90 degrees.
            slope_max_coverage:
                Maximum rock coverage on steep slopes, from zero to one.
                Defaults to one; zero disables cliff coverage.

        Technical:
            Uses the same slope filtering and smoothstep transition as snow.
            Invalid source pixels receive zero cliff coverage.

        Args:
            data_2d: Source raster arrays indexed by source name.
            masks_2d: Source validity masks indexed by source name.
            name: Factor identifier used in diagnostics.
            lib_ctx: Rendering context containing source names and parameters.

        Returns:
            Two-dimensional float32 cliff coverage in [0, 1].
        """
        op = "cliff_mask"
        params = lib_ctx.spec.params
        sources = list(lib_ctx.spec.sources or [])
        if len(sources) != 1:
            raise JobError(
                f"Factor '{name}' ({op}) requires exactly 1 source; "
                f"configured {len(sources)}."
            )
        _require_params(name, op, params, "slope_start_deg", "slope_full_deg")
        source_key = sources[0]
        raw = data_2d.get(source_key)
        if raw is None:
            raise JobError(
                f"Factor '{name}' ({op}) requires slope source '{source_key}', "
                "but it is unavailable."
            )
        slope = np.asarray(raw, dtype=np.float32)
        if slope.ndim == 3 and slope.shape[-1] == 1:
            slope = slope[..., 0]
        if slope.ndim != 2 or slope.shape != lib_ctx.target_shape:
            raise ValueError(
                f"UPSTREAM CONTRACT VIOLATION: Source '{source_key}' for factor "
                f"'{name}' has shape {slope.shape}; expected {lib_ctx.target_shape}."
            )
        validity = masks_2d.get(source_key)
        if validity is not None:
            validity = np.asarray(validity, dtype=np.float32)
            if validity.ndim == 3 and validity.shape[-1] == 1:
                validity = validity[..., 0]
            if validity.shape != slope.shape:
                raise ValueError(
                    f"UPSTREAM CONTRACT VIOLATION: Mask for '{source_key}' is "
                    f"{validity.shape}; expected {slope.shape}."
                )

        defaults = {
            "slope_median_px": 3,
            "slope_blur_px": 0.0,
            "slope_max_coverage": 1.0,
        }
        values = {}
        for key in (*defaults, "slope_start_deg", "slope_full_deg"):
            raw_value = params.get(key, defaults.get(key))
            try:
                value = float(raw_value)
            except (TypeError, ValueError, OverflowError) as exc:
                raise JobError(
                    f"Factor '{name}' ({op}) parameter '{key}' must be numeric."
                ) from exc
            if isinstance(raw_value, bool) or not np.isfinite(value):
                raise JobError(
                    f"Factor '{name}' ({op}) parameter '{key}' must be finite and numeric."
                )
            values[key] = value

        median = values["slope_median_px"]
        blur = values["slope_blur_px"]
        start = values["slope_start_deg"]
        full = values["slope_full_deg"]
        coverage = values["slope_max_coverage"]
        if median < 0 or not median.is_integer():
            raise JobError(
                f"Factor '{name}' ({op}) slope_median_px must be a nonnegative integer."
            )
        _require_nonnegative(name, op, "slope_blur_px", blur)
        _require_unit_interval(name, op, "slope_max_coverage", coverage)
        max_slope_deg = 90.0
        if not 0.0 <= start < full <= max_slope_deg:
            raise JobError(
                f"Factor '{name}' ({op}) requires 0 <= slope_start_deg < "
                f"slope_full_deg <= {max_slope_deg:g}; got {start}, {full}."
            )
        valid = np.isfinite(slope)
        if validity is not None:
            valid &= validity > 0.0
        if not np.all(valid):
            # Fill invalid samples from their nearest valid neighbor before
            # spatial filtering, so NoData values cannot create cliff edges.
            if not np.any(valid):
                return np.zeros(slope.shape, dtype=np.float32)
            indices = ndimage.distance_transform_edt(
                ~valid, return_distances=False, return_indices=True,
            )
            slope = slope[tuple(indices)]
        steepness = _slope_transition(
            slope,
            slope_median_px=int(median),
            slope_blur_px=blur,
            slope_start_deg=start,
            slope_full_deg=full,
        )
        return np.where(valid, steepness * coverage, 0.0).astype(
            np.float32, copy=False,
        )

    @staticmethod
    @factor_op("constrained_signal")
    def constrained_signal(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Create a geographic mask that fades or disappears under a second constraint.

        Use one raster to define where an effect is present and another to restrict
        it—for example, allow an environmental overlay only on gentler slopes.
        Separate thresholds and fade widths control the main mask and the suppression.
        Optional noise makes the first boundary irregular; constraint smoothing
        softens the restricted areas.

        Configuration:
            noise_id:
                Optional noise profile for irregularizing the primary boundary.
                Only used when ``jitter_amt`` is positive.

            jitter_amt:
                Noise displacement applied to the primary source before
                thresholding, in source units. Zero disables it; higher values
                create rougher edges.

            start:
                Schema-declared primary threshold, but the runtime currently
                requires ``zero_at`` instead. This naming mismatch must be
                corrected before relying on this field.

            fade:
                Width of the primary mask transition in source units. Zero gives
                a hard cutoff; larger values soften the boundary.

            invert_signal:
                Invert the primary mask before applying the constraint. Use to
                select lower rather than higher source values.

            constraint_start:
                Value in the second raster at which suppression begins. Uses the
                constraint raster’s units, such as slope degrees.

            constraint_fade:
                Range over which the second raster reduces the mask to zero.
                Zero makes an abrupt cutoff; larger values soften suppression.

            constraint_bleed:
                Gaussian smoothing of the constraint penalty in pixels. Zero
                disables it; small values soften sharp restricted boundaries.

        Technical:
            The runtime requires ``zero_at`` for the primary threshold; the
            existing docstring/schema references ``start``. The field names
            should be reconciled in the schema and implementation. Two raster
            sources are required.

        Args:
            data_2d: Source raster arrays indexed by source name.
            masks_2d: Source validity masks indexed by source name.
            name: Identifier of the factor being evaluated.
            lib_ctx: Rendering context containing ``spec.sources``,
                ``spec.params``, and operation-specific services.

        Returns:
            Two-dimensional factor array for the current tile."""
        params = lib_ctx.spec.params
        _require_sources(name, "constrained_signal", lib_ctx.spec.sources, count=2)
        _require_params(
            name,
            "constrained_signal",
            params,
            "zero_at",
            "fade",
            "constraint_start",
            "constraint_fade",
        )

        primary_key = lib_ctx.spec.sources[0]
        constraint_key = lib_ctx.spec.sources[1]
        primary_data = data_2d.get(primary_key)
        constraint_data = data_2d.get(constraint_key)

        if primary_data is None:
            raise JobError(
                f"Factor '{name}' (constrained_signal) requires source "
                f"'{primary_key}', but it is unavailable."
            )
        if constraint_data is None:
            raise JobError(
                f"Factor '{name}' (constrained_signal) requires source "
                f"'{constraint_key}', but it is unavailable."
            )

        # Optional jitter .
        jitter_amt = float(params.get("jitter_amt", 0.0))
        _require_nonnegative(name, "constrained_signal", "jitter_amt", jitter_amt)

        noise_id = params.get("noise_id", "none")
        if jitter_amt > 0.0:
            if not noise_id or noise_id == "none":
                raise JobError(
                    f"Factor '{name}' (constrained_signal) has jitter_amt={jitter_amt} "
                    "but no noise_id."
                )

            noise_provider = lib_ctx.noises.get(noise_id)
            if noise_provider is None:
                raise JobError(
                    f"Factor '{name}' (constrained_signal) references unknown "
                    f"noise id '{noise_id}'."
                )

            noise = np.squeeze(noise_provider.window_noise(lib_ctx.window))
            effective_signal = primary_data + ((noise - 0.5) * 2.0 * jitter_amt)
        else:
            effective_signal = primary_data

        # Primary transition. These values define semantics and are mandatory.
        zero_at = float(params["zero_at"])
        fade = float(params["fade"])
        _require_nonnegative(name, "constrained_signal", "fade", fade)

        invert_signal = bool(params.get("invert_signal", False))

        if fade > 0.0:
            t = ((effective_signal - zero_at) / fade).clip(0.0, 1.0)
            mask = t * t * (3.0 - 2.0 * t)
        else:
            mask = (effective_signal >= zero_at).astype(np.float32)

        if invert_signal:
            mask = 1.0 - mask

        # Constraint transition. These values also define semantics and are mandatory.
        constraint_start = float(params["constraint_start"])
        constraint_fade = float(params["constraint_fade"])
        _require_nonnegative(
            name, "constrained_signal", "constraint_fade", constraint_fade
        )

        if constraint_fade > 0.0:
            penalty_step = (
                (constraint_data - constraint_start) / constraint_fade
            ).clip(0.0, 1.0)
            penalty = 1.0 - penalty_step
        else:
            penalty = (constraint_data < constraint_start).astype(np.float32)

        # Optional spatial spreading is disabled by default.
        constraint_bleed = float(params.get("constraint_bleed", 0.0))
        _require_nonnegative(
            name, "constrained_signal", "constraint_bleed", constraint_bleed
        )
        if constraint_bleed > 0.0:
            penalty = ndimage.gaussian_filter(penalty, sigma=constraint_bleed)

        return np.squeeze(mask * penalty)

    @staticmethod
    @factor_op("raster_calculator")
    def expression(
            data_2d: dict[str, np.ndarray], masks_2d: dict[str, np.ndarray],
            name: str, lib_ctx: "FactorContext",
    ) -> np.ndarray:
        """Calculate a factor from a mathematical expression over raster values.

        Use raster calculations to combine existing sources or factors into a derived
        surface control—for example, a thresholded or weighted combination of
        terrain attributes. The expression is evaluated for each pixel in the tile.

        Technical:
            Evaluates an expression compiled earlier and cached by factor name.
            Available variables include listed sources, required factors, and
            ``SAFE_FUNCTIONS``. Source validity masks are combined for the
            output."""
        code = lib_ctx.expression_cache.get(name)
        if code is None:
            raise RuntimeError(f"raster_calculator for '{name}' was not pre-compiled.")

        namespace: dict[str, Any] = dict(SAFE_FUNCTIONS)
        valid_mask = np.ones(lib_ctx.target_shape, dtype=np.float32)

        for d_key in lib_ctx.spec.sources or []:
            if d_key not in data_2d:
                raise JobError(
                    f"Factor '{name}' (raster_calculator) requires source '{d_key}', "
                    "but it is unavailable."
                )
            arr = np.squeeze(np.asarray(data_2d[d_key], dtype=np.float32))
            if arr.shape != lib_ctx.target_shape:
                raise ValueError(f"Source '{d_key}' has shape {arr.shape}, "
                                 f"expected {lib_ctx.target_shape}.")
            namespace[d_key] = arr

            mask = masks_2d.get(d_key)
            if mask is not None:
                valid_mask *= np.squeeze(np.asarray(mask, dtype=np.float32))

        for f_key in lib_ctx.spec.required_factors or []:
            if f_key not in lib_ctx.factors:
                raise JobError(
                    f"Factor '{name}' (raster_calculator) requires factor '{f_key}', "
                    "but it is unavailable."
                )
            arr = np.squeeze(np.asarray(lib_ctx.factors[f_key], dtype=np.float32))
            if arr.shape != lib_ctx.target_shape:
                raise ValueError(f"Factor '{f_key}' has shape {arr.shape}, "
                                 f"expected {lib_ctx.target_shape}.")
            namespace[f_key] = arr

        try:
            result = eval(code, {"__builtins__": {}}, namespace)
        except Exception as exc:
            raise JobError(
                f"Factor '{name}' (raster_calculator) expression failed: {exc}"
            ) from exc

        result = np.asarray(result, dtype=np.float32)

        if result.shape == ():
            result = np.full(lib_ctx.target_shape, float(result), dtype=np.float32)

        if result.shape != lib_ctx.target_shape:
            raise JobError(
                f"Factor '{name}' (raster_calculator) expression returned shape "
                f"{result.shape}; expected {lib_ctx.target_shape}."
            )

        return result * valid_mask
