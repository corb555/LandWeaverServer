"""Create the RGB color surfaces used in the final map.

Choose a surface operation based on the kind of geographic data you want
colorized:

- **Theme** (``theme``): Color discrete categories, such as vegetation,
  geology, or land cover, using their assigned theme colors.
- **Ramp** (``ramp``): Color continuous values, such as elevation or
  precipitation, using a configured color ramp.

After a surface is created, the **Color Mottle** (``color_mottle``)
modifier can add subtle, noise-driven color variation to large uniform
areas without changing their geographic classifications.

Technical:
    Surface providers are registered by operation name and produce RGB
    tiles. The modifier operates on a supplied image in place. The engine
    obtains color ramps, noise signals, and style resources upstream.
"""

from dataclasses import dataclass
import logging
from functools import wraps
from typing import Callable, Dict, Any, Tuple

from landweaverserver.common.errors import JobError

import numpy as np
from rasterio.windows import Window
from scipy.interpolate import interp1d

# surface_library.py
SURFACE_PROVIDER_REGISTRY: Dict[str, Callable] = {}
MODIFIER_REGISTRY: Dict[str, Callable] = {}
LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SurfaceContext:
    """Provide the resources shared by surface operations for one render tile.

    Technical:
        The context carries configuration, shared-memory noise providers,
        source-window coordinates, prepared color-ramp interpolators, and the
        tile's output shape.

    Attributes:
        cfg: Current render configuration.
        noises: Noise providers attached to shared memory.
        window: Source-window coordinates for the tile.
        surfaces: Precomputed color-ramp interpolators indexed by surface key.
        target_shape: Tile height and width, in pixels.
    """
    cfg: Any  # RenderConfig
    noises: Any  # NoiseLibrary (already attached to SHM)
    window: Window  # Current tile window
    surfaces: Dict[Any, interp1d]  # Pre-calculated color ramps
    target_shape: Tuple[int, int]  # (H, W) for the current tile


def surface_op(surface_op_name: str):
    """Register a renderer for a named surface operation.

    Technical:
        The decorated provider receives six arguments. Missing results become
        all-zero RGB tiles; two-dimensional results are expanded to three
        channels. Outputs are converted to ``float32``.

    Args:
        surface_op_name: Operation name used by the surface registry and YAML
            ``surfaces.<name>.op`` field.

    Returns:
        A decorator that registers the provider and normalizes its output.
    """

    def decorator(func):
        @wraps(func)
        def wrapper(ctx, spec, data_2d, masks_2d, factors_2d, style_engine):
            # Pass all 6 arguments to the underlying provider function
            res = func(ctx, spec, data_2d, masks_2d, factors_2d, style_engine)

            if res is None:
                # A black substitute is indistinguishable from a successfully
                # rendered tile, so treat this as a broken provider contract.
                message = (f"Surface provider {surface_op_name!r} for "
                           f"{getattr(spec, 'key', '<unknown>')!r} returned None; "
                           f"window={ctx.window}")
                LOGGER.error(message)
                raise JobError(message)

            # Coerce to RGB if needed
            if res.ndim == 2:
                res = np.stack([res] * 3, axis=-1)

            return res.astype("float32", copy=False)

        SURFACE_PROVIDER_REGISTRY[surface_op_name] = wrapper
        return wrapper

    return decorator


@surface_op("theme")
def theme_operator(ctx: SurfaceContext, spec, data_2d, masks_2d, factors_2d, style_engine):
    """Color classified raster categories with theme colors.

    A ``theme`` surface converts category IDs in a source raster into the
    colors assigned by the theme palette. Each category receives a distinct
    color rather than a position along a gradient.

    **Best for:** Vegetation, geology, land cover, and other classified data.

    **Set up:** Choose a ``source`` raster whose category IDs match the
    configured theme. The theme palette determines the resulting colors.

    Configuration:
        source:
            Raster of category IDs to color. Its IDs must match the configured
            theme categories; otherwise the expected colors cannot be assigned.

    Technical:
        Category colors are resolved by the style engine using a tile context.
        The operation raises ``JobError`` when the specified source is missing.

    Args:
        ctx: Shared surface context for the current tile.
        spec: Surface specification containing ``source`` and ``key``.
        data_2d: Source rasters indexed by source name.
        masks_2d: Source validity masks (not read directly here).
        factors_2d: Computed factors (not read directly here).
        style_engine: Theme-style engine that resolves category colors.

    Returns:
        NumPy array containing the rendered color surface for this tile.
    """
    theme_ids = data_2d.get(spec.source)

    if theme_ids is None:
        available_keys = list(data_2d.keys())
        raise JobError(
            f"Surface '{spec.key}' (theme) requires source '{spec.source}', "
            f"but it is unavailable. Available sources: {available_keys}"
        )

    # smoothed_ids = style_engine.get_smoothed_ids(theme_ids)
    tile_ctx = style_engine.build_tile_context(theme_ids, window=ctx.window)

    return style_engine.get_theme_surface(theme_ids, ctx, tile_ctx=tile_ctx, )


@surface_op("ramp")
def ramp_operator(ctx: SurfaceContext, spec, data_2d, masks_2d, factors_2d, style_engine):
    """Color continuous geographic values with a color ramp.

    A ``ramp`` surface maps values from an ``input_factor`` onto a selected
    ``color_ramp``. Each pixel's factor value determines its color, creating
    a gradual transition instead of separate category colors.

    **Best for:** Elevation, rainfall, terrain indices, and other smoothly
    varying data.

    **Set up:** Choose the factor to color and the ramp to apply. The ramp
    should suit the factor's value range.

    Configuration:
        input_factor:
            Continuous factor to color, such as elevation or rainfall.
            Its value range should be appropriate for the chosen ramp.

        color_ramp:
            Key of a color ramp declared under ``files``. The ramp maps
            input-factor values to the desired color progression.

    Technical:
        Uses the surface's precomputed color-ramp interpolator. Missing
        factors or interpolators raise ``JobError``.

    Args:
        ctx: Shared context holding precomputed color-ramp interpolators.
        spec: Surface specification containing ``input_factor`` and ``key``.
        data_2d: Source rasters (not read directly here).
        masks_2d: Source masks (not read directly here).
        factors_2d: Computed factor arrays indexed by factor name.
        style_engine: Theme-style engine (not read directly here).

    Returns:
        NumPy array containing interpolated colors for the input factor.
    """
    f_id = spec.input_factor
    if not f_id:
        raise JobError(
            f"Surface '{spec.key}' (ramp) is missing required input_factor."
        )

    factor_val = factors_2d.get(f_id)
    if factor_val is None:
        raise JobError(
            f"Surface '{spec.key}' (ramp) requires factor '{f_id}', "
            "but it is unavailable."
        )

    interp_func = ctx.surfaces.get(spec.key)
    if interp_func is None:
        raise JobError(
            f"Surface '{spec.key}' (ramp) has no configured color ramp."
        )

    return interp_func(factor_val)


def register_modifier(mod_id: str):
    """Register a named color modifier for use by rendering operations.

    Technical:
        Stores the decorated function in the modifier registry.

    Args:
        mod_id: Name used to locate the modifier in the registry.

    Returns:
        A decorator that registers the supplied modifier function.
    """
    def decorator(func):
        MODIFIER_REGISTRY[mod_id] = func
        return func

    return decorator


@register_modifier("color_mottle")
def mottle_color(img_block, noise_signal, profile, baked_vector):
    """Add natural-looking color variation to a rendered surface.

    The ``color_mottle`` modifier introduces noise-driven RGB shifts across
    a surface. It breaks up broad, flat-looking areas while keeping the
    underlying geographic classifications intact.

    **Best for:** Adding texture to large areas of vegetation, rock, or soil.

    **Set up:** Three settings control the effect:

    - ``shift_noise_id`` selects the noise pattern and patch size.
    - ``rgb_shift_vector`` controls the direction of red, green, and blue shifts.
    - ``max_rgb_shift`` controls the overall strength.

    **Tip:** Start with a small maximum shift. Increase it until the texture
    is visible without overpowering the underlying palette.

    Configuration:
        shift_noise_id:
            Noise profile controlling the shape, size, and distribution of
            the color patches. Choose a profile suited to the texture scale.

        rgb_shift_vector:
            Three relative RGB shift directions. Positive values increase
            a channel; negative values decrease it. Balance the channels to
            avoid an unwanted overall color cast.

        max_rgb_shift:
            Maximum strength of the noise-driven RGB shift. Start small for
            subtle texture; larger values produce more pronounced mottling.

    Technical:
        The caller prepares the noise signal and the scaled ``baked_vector``.
        This function adds their per-channel product directly to ``img_block``
        in place; it does not interpret the YAML fields itself.

    Args:
        img_block: RGB image array with shape ``(H, W, 3)``; modified in place.
        noise_signal: Noise signal with shape ``(H, W, 1)``.
        profile: Modifier profile passed by the caller; unused here.
        baked_vector: Three precomputed RGB channel shifts. Each shift is
            multiplied by the noise value at each pixel.

    Returns:
        The same RGB image array, modified in place.
    """
    # noise_signal[..., 0] is a zero-cost view of (H, W)
    ns = noise_signal[..., 0]

    # Process channels individually to avoid allocating a large (H, W, 3) temporary
    # This is 4-6x faster than broadcasting in this specific case.
    img_block[..., 0] += ns * baked_vector[0]
    img_block[..., 1] += ns * baked_vector[1]
    img_block[..., 2] += ns * baked_vector[2]

    return img_block
