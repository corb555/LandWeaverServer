"""Resolve categorical theme metadata, colors and spatial influence masks.

ThemeEngine loads QML category IDs and colors and combines them with
configured theme_factors. It prepares lookup tables for RGB colors and
noise-driven color shifts, and exposes per-tile category analysis to factor
and surface providers. FactorLibrary.theme_composite combines refined
category influence masks; surface_library.theme requests the RGB surface.

The shared refine_signal function implements blur, baseline coverage
reduction, signed noise modulation, contrast and strength for category and
other factor masks. RGB color variation is separate from mask refinement
and from the surface_library color_mottle modifier.
"""

import collections
from dataclasses import dataclass
from typing import Dict, Optional, Any

from landweaverserver.common.errors import JobError
from landweaverserver.render.qml_palette import QmlPalette, _parse_color_attr
from landweaverserver.render.render_config import RenderConfig
from landweaverserver.render.utils import optimized_blur
import numpy as np

MEDIAN_FILTER_SIZE = 3
EPSILON = 1e-6

BACKGROUND_THEME_ID = 0
LUT_SIZE = 256
CLAIM_THRESHOLD = 0.2



# theme_registry.py

@dataclass(frozen=True, slots=True)
class ThemeRuntimeSpec:
    """Resolved rendering settings for a single QML theme category.

    Attributes:
        label: QML category label.
        theme_id: Numeric category identifier.
        rgb: QML base color as red, green, and blue components.
        strength: Final mask signal multiplier.
        blur_px: Gaussian blur radius for the mask.
        coverage_reduction: Baseline reduction of mask coverage.
        noise_strength: Signed noise amplitude multiplier.
        noise_id: Noise profile for influence-mask shaping.
        contrast: Gain around the mask midpoint.
        smoothing_radius: Stored smoothing setting; not used directly here.
        shift_noise_id: Noise profile for RGB color variation.
        max_rgb_shift: Magnitude multiplier for RGB shifts.
        rgb_shift_vector: Signed per-channel shift weights.
        enabled: Whether the category participates in processing.
    """

    label: str
    theme_id: int
    rgb: tuple[int, int, int]

    strength: float = 1.0
    blur_px: float = 0.0
    coverage_reduction: float = 0.0
    noise_strength: float = 0.0
    noise_id: str = "none"
    contrast: float = 1.0

    smoothing_radius: float = 0.0

    shift_noise_id: Optional[str] = None
    max_rgb_shift: float = 0.0
    rgb_shift_vector: tuple[float, float, float] = (0.0, 0.0, 0.0)

    enabled: bool = True


@dataclass(slots=True)
class ThemeTileContext:
    """Per-tile shared theme analysis.

    Args:
        theme_ids: Raw or smoothed theme ID raster for the tile.
        present_ids: Set of theme IDs present in this tile.
        active_specs: Active runtime specs that are both configured and present.
        masks_by_id: Binary float masks keyed by theme ID.
    """

    theme_ids: np.ndarray
    present_ids: set[int]
    active_specs: list[ThemeRuntimeSpec]
    masks_by_id: Dict[int, np.ndarray]


class ThemeEngine:
    """Manage categorical theme metadata and per-category rendering controls.

    Theme IDs and base colors come from the QML palette. The ``theme_factors``
    mapping supplies per-category controls for edge refinement and color shifts.
    Entries are matched to QML category labels before building runtime specs.

    Args:
        cfg: Render configuration supplying theme metadata and category settings.

    Configuration:
        sources:
            In theme_composite.sources, list the logical name of the categorical
            theme raster used to calculate the composite influence mask (for
            example, [theme]). The operation reads the first listed source;
            supply one raster whose category IDs correspond to the QML palette.
            Per-category masks are refined using theme_factors, combined by
            maximum influence, and gated by the source validity mask. The
            resulting factor contains influence values, not category IDs.

        enabled:
            Determines whether a configured category participates in theme
            processing. Defaults to true. When false, the category is omitted
            from active runtime specifications even if its ID is present in the
            QML palette. This is useful for disabling a category's processing
            without deleting its settings. It does not change the category's
            numeric ID or remove the corresponding pixels from source rasters.

        blur_px:
            Gaussian blur radius, in pixels, applied to a category's influence
            mask by ``refine_signal`` before noise and contrast adjustments.
            Zero is the default and leaves boundaries unblurred. Small positive
            values soften hard classification edges; larger values produce
            broader transitions and can cause neighboring categories to overlap.
            In theme compositing, overlapping influence masks compete, so this
            controls edge softness rather than directly altering QML colors.

        coverage_reduction:
            Baseline fraction of mask coverage removed, from zero to one.
            Zero retains the original coverage. Independent of noise strength.

        noise_strength:
            Nonnegative multiplier of signed noise. For normalized noise with
            standard deviation 0.1, one gives a standard deviation of 10
            percentage points at full coverage, before shaping and clipping.
            Zero disables variation without changing baseline reduction.

        noise_id:
            Profile used for influence-mask variation. ``none`` disables noise
            variation, but does not disable baseline coverage reduction.
            RGB variation is controlled separately by ``shift_noise_id``.

        contrast:
            Sets the gain of the category influence mask around the midpoint
            0.5 during ``refine_signal``. A value of 1 is neutral and the
            default. Values above 1 sharpen the transition between weak and
            strong influence; values between 0 and 1 compress differences
            toward the midpoint. The adjusted mask is clipped to 0–1. Use
            moderate changes because high contrast can harden otherwise softly
            blurred or noise-perturbed boundaries.

        strength:
            Multiplies the category influence signal after blur, noise, and
            contrast have been applied in ``refine_signal``. The default is 1,
            which leaves the refined result unchanged. Smaller nonnegative
            values reduce the category's influence; zero removes it from
            competing coverage without changing its source ID. Theme strength
            is constrained to 0–1. Unlike ``contrast``, this is an overall
            amplitude control.

        smoothing_radius:
            Configured smoothing value stored in each ``ThemeRuntimeSpec``.
            Zero is the default. The supplied ``theme_engine`` implementation
            records this value but does not directly use it when generating
            lookup tables or refining masks. Do not assume it currently changes
            rendered output without verifying a downstream consumer. It is
            distinct from ``blur_px``, which is directly applied as Gaussian
            smoothing by ``refine_signal``.

        shift_noise_id:
            Selects the noise profile used to vary a category's RGB color
            values in the final theme surface. Without a profile, the category
            keeps its QML base color. When set, the engine constructs a
            per-profile color-shift lookup table and samples that noise during
            rendering. The effect also requires ``max_rgb_shift`` above zero
            and a nonzero ``rgb_shift_vector``. This controls color texture,
            independently of the ``noise_id`` used for mask modulation.

        max_rgb_shift:
            Scales the per-channel ``rgb_shift_vector`` to determine the
            magnitude of noise-driven color variation. Zero is the default and
            disables RGB shifts. Larger values permit stronger changes in
            rendered color, with the final RGB result clipped to 0–255. The
            effective channel shift is the product of this setting, the
            corresponding vector component, and the noise signal. Start small
            to preserve the category's original QML palette color.

        rgb_shift_vector:
            Three numeric components specifying the direction and relative
            strength of noise-driven red, green, and blue channel changes.
            The default ``(0, 0, 0)`` produces no shift. Positive components
            raise a channel where the noise signal is positive; negative
            components lower it. The vector is multiplied by ``max_rgb_shift``
            before being stored in the color lookup table. Use restrained
            values to introduce subtle color variation without changing the
            category's overall identity.
    """

    def __init__(self, cfg: Any):
        self.cfg = cfg
        # Identity Mappings
        self._name_to_id: Dict[str, int] = {}
        self._id_to_color: Dict[int, tuple[int, int, int]] = {}

        #  Runtime State
        self.qml_palette: Optional[Any] = None
        self.lut_rgb: Optional[np.ndarray] = None

        # Processed Specs
        self._runtime_specs_by_label: Dict[str, ThemeRuntimeSpec] = {}
        self._runtime_specs_by_id: Dict[int, ThemeRuntimeSpec] = {}

    @property
    def name_to_id(self) -> Dict[str, int]:
        """Return mapping from label -> theme ID."""
        return self._name_to_id

    @property
    def runtime_specs_by_label(self) -> Dict[str, ThemeRuntimeSpec]:
        """Return active/inactive runtime specs keyed by label."""
        return self._runtime_specs_by_label

    @property
    def runtime_specs_by_id(self) -> Dict[int, ThemeRuntimeSpec]:
        """Return runtime specs keyed by theme ID."""
        return self._runtime_specs_by_id

    def load_metadata(self, render_cfg: RenderConfig) -> None:
        """Load QML category metadata and rebuild runtime theme specifications.

        Resolve the theme_qml file, reset existing metadata and invalidate derived
        color lookup tables. Match configured theme_factors by QML category label.

        Args:
            render_cfg: Render configuration supplying palette and category settings.

        Raises:
            JobError: If category configuration is invalid or references unknown labels.
        """
        self.cfg = render_cfg

        # 1. Get theme ids and colors from QML file
        qml_path = render_cfg.resolve_file("theme_qml", used_by="theme metadata",
                                           require_exists=True, )
        self.qml_palette = QmlPalette.load(qml_path)

        # 2. Reset metadata and invalidate derived style state.
        self._id_to_color.clear()
        self._runtime_specs_by_label.clear()
        self._runtime_specs_by_id.clear()
        self.lut_rgb = None
        self.lut_shifts_by_noise = None

        # 3. Get Labels and Colors from QML
        self._name_to_id.clear()
        self._name_to_id.update(self.qml_palette.value_by_label)

        for value_str, entry in self.qml_palette.entries_by_value.items():
            rgb = _parse_color_attr(entry.color_hex)
            if rgb:
                self._id_to_color[int(value_str)] = rgb

        # 4. Build runtime specs from the dedicated top-level theme categories.
        categories_cfg = self._extract_theme_category_config(render_cfg)
        self._build_runtime_specs(render_cfg, categories_cfg)

    def _build_runtime_specs(self, render_cfg: Any, categories_cfg: Dict[str, Any]) -> None:
        """Constructs ThemeRuntimeSpecs from the consolidated categories dictionary."""

        for label, theme_id in self._name_to_id.items():
            #  Looking directly into the categories dictionary
            cat_cfg = categories_cfg.get(label)
            if cat_cfg is None:
                continue

            for field in ("noise_id", "shift_noise_id"):
                noise_id = cat_cfg.get(field, "none" if field == "noise_id" else None)
                if noise_id is None and field == "shift_noise_id":
                    continue
                if noise_id == "none" and field == "noise_id":
                    continue
                if not isinstance(noise_id, str) or noise_id not in render_cfg.noises:
                    raise JobError(
                        f"theme_factors.{label}.{field}: unknown noise profile {noise_id!r}. "
                        f"Available profiles: {sorted(render_cfg.noises)}.")

            if "noise_strength" in cat_cfg and "coverage_reduction" not in cat_cfg:
                raise JobError(f"theme_factors.{label}: coverage_reduction must be explicit when noise_strength is configured.")

            enabled = cat_cfg.get("enabled", True)
            if not enabled:
                continue

            if not 0 <= theme_id < LUT_SIZE:
                raise JobError(f"Theme {label!r}: category ID {theme_id} is outside the LUT range.")
            if theme_id not in self._id_to_color:
                raise JobError(f"Theme {label!r}: missing QML color for category ID {theme_id}.")
            rgb = self._id_to_color[theme_id]

            # Use .get() with defaults for all tuning parameters
            rgb_shift_vector = cat_cfg.get("rgb_shift_vector", (0.0, 0.0, 0.0))

            try:
                spec = ThemeRuntimeSpec(label=label, theme_id=theme_id, rgb=rgb,
                                        strength=float(cat_cfg.get("strength", 1.0)),
                                        blur_px=float(cat_cfg.get("blur_px", 0.0)),
                                        coverage_reduction=float(cat_cfg.get("coverage_reduction", 0.0)),
                                        noise_strength=float(cat_cfg.get("noise_strength", 0.0)),
                                        noise_id=str(cat_cfg.get("noise_id", "none")),
                                        contrast=float(cat_cfg.get("contrast", 1.0)),
                                        smoothing_radius=float(
                                            cat_cfg.get("smoothing_radius", 0.0)),
                                        shift_noise_id=cat_cfg.get("shift_noise_id"),
                                        max_rgb_shift=float(cat_cfg.get("max_rgb_shift", 0.0)),
                                        rgb_shift_vector=tuple(float(v) for v in rgb_shift_vector),
                                        enabled=True)

                self._runtime_specs_by_label[label] = spec
                self._runtime_specs_by_id[theme_id] = spec

            except (TypeError, ValueError, OverflowError) as e:
                raise JobError(f"theme_factors.{label}: invalid settings: {e}") from e

    def _extract_theme_category_config(self, render_cfg: Any) -> Dict[str, Any]:
        """Return configured theme categories keyed by QML label."""
        theme_factors = getattr(render_cfg, "theme_factors", {}) or {}
        unknown = sorted(set(theme_factors) - self._name_to_id.keys())
        if unknown:
            raise JobError(f"theme_factors: categories missing from QML palette: {unknown}.")
        return theme_factors

    def load_theme_style(self) -> None:
        """Build and cache lookup tables for RGB colors and noise-driven shifts.

        Reuse the existing tables if initialized. Group pre-scaled category shift
        vectors by noise profile so the surface renderer can sample each profile
        and apply its channel contributions across the tile.
        """
        if self.lut_rgb is not None:
            return

        # LUT 1: Base Colors
        self.lut_rgb = np.zeros((LUT_SIZE, 3), dtype=np.uint8)

        # LUT 2: Mottle Vectors (Pre-multiplied by intensity)
        # We group these by Noise ID because different themes might use different noises.
        self.lut_shifts_by_noise = collections.defaultdict(
            lambda: np.zeros((LUT_SIZE, 3), dtype=np.float32))

        for theme_id, spec in self._runtime_specs_by_id.items():
            if not 0 <= theme_id < LUT_SIZE:
                raise JobError(f"Theme {spec.label!r}: category ID {theme_id} is outside the LUT range.")

            # Populate Color
            self.lut_rgb[theme_id] = spec.rgb

            # Populate Shift Vector for the specific noise this theme uses
            if spec.shift_noise_id and spec.max_rgb_shift > 0:
                baked_vec = np.array(spec.rgb_shift_vector, dtype=np.float32) * spec.max_rgb_shift
                self.lut_shifts_by_noise[spec.shift_noise_id][theme_id] = baked_vec

        # Handle Background (Force 0)
        self.lut_rgb[BACKGROUND_THEME_ID] = (0, 0, 0)

    def build_tile_context(self, theme_ids: np.ndarray, *, window: Any = None) -> ThemeTileContext:
        """Build tile-local theme state, omitting unconfigured or disabled categories.

        Args:
            theme_ids: Category values present in the tile.
            window: Optional raster window for pinpointing diagnostics.

        Returns:
            Active category specifications and masks for this tile.
        """
        present_ids = set(np.unique(theme_ids).tolist())
        active_specs: list[ThemeRuntimeSpec] = []
        masks_by_id: Dict[int, np.ndarray] = {}

        for theme_id in present_ids:
            if theme_id == BACKGROUND_THEME_ID:
                continue

            spec = self._runtime_specs_by_id.get(theme_id)
            if spec is None:
                continue
            if not spec.enabled:
                # Explicitly disabled categories are intentionally omitted.
                continue

            active_specs.append(spec)
            masks_by_id[theme_id] = (theme_ids == theme_id).astype(np.float32)

        return ThemeTileContext(theme_ids=theme_ids, present_ids=present_ids,
                                active_specs=active_specs, masks_by_id=masks_by_id, )

    def get_theme_surface(self, theme_ids: np.ndarray, ctx: Any, **kwargs) -> np.ndarray:
        """Generate an RGB tile from categorical IDs and configured color shifts.

        Initialize the color tables if necessary, look up base colors and apply
        noise-group shifts channel by channel. Clip the resulting float RGB array
        to [0, 255]. Category influence masks are calculated separately.

        Args:
            theme_ids: Categorical raster for the tile.
            ctx: Tile context supplying window geometry and noise providers.
            **kwargs: Additional caller context; not consumed by this method.

        Returns:
            Float32 RGB array with a trailing three-channel dimension.

        Raises:
            JobError: If a required noise provider is absent or its shape is invalid.
        """
        if self.lut_rgb is None:
            self.load_theme_style()

        indices = theme_ids.astype(np.uint8, copy=False)

        # 1. Base Color Lookup (One single allocation for the result)
        rgb_float = self.lut_rgb[indices].astype(np.float32)

        # 2. Apply Noise-Groups Channel-Wise
        for nid, shift_lut in self.lut_shifts_by_noise.items():
            noise_provider = _require_noise_provider(ctx, nid, "Theme RGB shift")

            # ns is (H, W) - a direct view of the noise
            noise = noise_provider.get_noise_signal(
                int(ctx.window.row_off), int(ctx.window.col_off), *indices.shape)
            if noise.shape != (*indices.shape, 1):
                raise JobError(f"Theme RGB shift: noise profile {nid!r} returned shape "
                               f"{noise.shape}; expected {(*indices.shape, 1)} at {ctx.window}.")
            ns = noise[..., 0]

            # Channel-wise math prevents massive float32 allocations
            for i in range(3):
                # shift_lut[:, i][indices] is a 2D (H, W) array
                rgb_float[..., i] += ns * shift_lut[:, i][indices]

        # 3. Final Cleanup
        if BACKGROUND_THEME_ID != 0:
            rgb_float[indices == BACKGROUND_THEME_ID] = 0.0

        return rgb_float.clip(0.0, 255.0, out=rgb_float)


def _require_noise_provider(ctx: Any, noise_id: str, operation: str) -> Any:
    """Resolve a required noise provider or reject the current render job.

    Args:
        ctx: Tile context containing available noise providers.
        noise_id: Configured noise profile identifier.
        operation: Description of the consuming operation.

    Returns:
        The requested noise provider.

    Raises:
        JobError: If the requested provider is unavailable.
    """
    provider = ctx.noises.get(noise_id)
    if provider is None:
        raise JobError(
            f"{operation}: noise profile {noise_id!r} unavailable at {ctx.window}. "
            f"Available providers: {sorted(ctx.noises.providers)}.")
    return provider


def refine_signal(mask: np.ndarray, params: Any, ctx: Any, diag_name: str = None) -> np.ndarray:
    """Refine a two-dimensional category or factor mask with blur and noise.

    The input is clipped to 0–1, optionally blurred and noise-modulated, then
    shaped by contrast and strength. Configuration is read from either a
    mapping or a parameter object; missing fields use the defaults below.

    Args:
        mask: Two-dimensional source influence mask.
        params: Mapping or object carrying refinement configuration.
        ctx: Rendering context providing noise profiles and window geometry.
        diag_name: Optional name included in shape-validation diagnostics.

    Configuration:
        blur_px:
            Gaussian blur radius in pixels. Zero is neutral; positive values
            soften the edges before noise modulation.

        coverage_reduction:
            Baseline fraction of coverage removed, from zero to one. Defaults
            to zero. Must be explicit when noise_strength is configured.

        noise_strength:
            Nonnegative multiplier of signed noise. Zero disables variation
            without changing baseline coverage. With normalized noise, one
            gives 0.1 standard deviation at full coverage before shaping.

        noise_atten_power:
            Attenuates both baseline reduction and noise variation by the
            blurred signal raised to this power. Zero applies equal relative
            modulation throughout the mask; higher values protect faint edges.

        noise_id:
            Profile sampled for variation. ``none`` disables variation only.

        contrast:
            Gain around the mask midpoint of 0.5. One is neutral; larger
            values sharpen differences and smaller values compress them.

        strength:
            Multiplies the result before final clipping to 0–1. One is neutral;
            zero suppresses the signal entirely.

        preserve_zero:
            When true, multiplies the refined result by the original mask,
            ensuring pixels with zero source signal remain zero after blurring.
            False is the default and permits softened transitions beyond edges.

    Returns:
        A two-dimensional float32-compatible influence array clipped to 0–1.

    Raises:
        ValueError: If the input mask is not two-dimensional.
        JobError: If a required noise provider is missing or returns an incompatible shape.
    """
    if mask.ndim != 2:
        raise ValueError(f"refine_organic_signal shape violation: 'mask' must be 2D (H,W). "
                         f"Got shape {mask.shape} for factor '{diag_name}'")

    def get_p(key, default):
        if isinstance(params, dict): return params.get(key, default)
        return getattr(params, key, default)

    blur_px = float(get_p("blur_px", 0.0))
    if isinstance(params, dict) and "noise_strength" in params and "coverage_reduction" not in params:
        raise JobError(f"Mask refinement {diag_name!r}: coverage_reduction must be explicit when noise_strength is configured.")
    coverage_reduction = float(get_p("coverage_reduction", 0.0))
    noise_strength = float(get_p("noise_strength", 0.0))
    noise_atten_power = float(get_p("noise_atten_power", 0.0))
    noise_id = get_p("noise_id", "none")
    contrast = float(get_p("contrast", 1.0))
    strength = float(get_p("strength", 1.0))
    preserve_zero = bool(get_p("preserve_zero", False))

    for key, value in (("coverage_reduction", coverage_reduction),
                       ("noise_strength", noise_strength),
                       ("noise_atten_power", noise_atten_power)):
        if not np.isfinite(value) or value < 0.0 or (key == "coverage_reduction" and value > 1.0):
            raise JobError(f"Mask refinement {diag_name or get_p('label', None)!r}: invalid {key}={value}.")

    # 3. EXECUTION STACK
    signal = np.clip(mask.astype(np.float32), 0.0, 1.0)

    # A. Initial blur
    if blur_px > 0.0:
        signal = optimized_blur(signal, sigma=blur_px)

    # B. Independent baseline coverage and signed noise variation.
    use_noise = noise_strength > 0.0 and noise_id != "none"
    if coverage_reduction > 0.0 or use_noise:
        attenuation = signal ** noise_atten_power
        modulation = -coverage_reduction
        if use_noise:
            noise_provider = _require_noise_provider(
                ctx, noise_id, f"Mask refinement {diag_name or get_p('label', None)!r}")
            noise_2d = noise_provider.window_noise(ctx.window).astype(np.float32)
            if noise_2d.shape != signal.shape:
                raise JobError(
                    f"UPSTREAM ERROR: Noise Provider '{noise_id}' returned shape "
                    f"{noise_2d.shape}; expected {signal.shape}.")
            modulation = modulation + noise_strength * noise_2d
        signal = signal * (1.0 + attenuation * modulation)

    # C. Signal Shaping
    if contrast != 1.0:
        signal = np.clip((signal - 0.5) * contrast + 0.5, 0.0, 1.0)

    # Final enforcement: If preserve_zero is true, reapply the original input
    # signal as a final gate. This keeps zero-valued source regions at zero while
    # still allowing blur and noise to soften transitions within supported areas.
    if preserve_zero:
        signal = signal * np.clip(mask.astype(np.float32), 0.0, 1.0)

    final_res = np.clip(signal * strength, 0.0, 1.0)

    return final_res
