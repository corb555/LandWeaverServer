"""Prepare color resources and synthesize the RGB surfaces required by a job.

SurfaceEngine resolves configured ramp files, builds FastRamp lookup tables
and prepares modifier execution plans. For each compute window it dispatches
providers from surface_library, applies configured modifiers and validates
anchor-aligned RGB geometry. render_task passes the resulting surfaces to
CompositingEngine after cropping any halo margins.

This engine owns resource preparation and dispatch; surface_library owns
individual synthesis and modifier algorithms. Opacity is represented by
factors rather than by a fourth channel in ramp surfaces.
"""

import hashlib
import logging
from pathlib import Path
from typing import Dict, Any, Optional, Iterable, Final, Callable

from landweaverserver.common.errors import JobError
from landweaverserver.common.keys import RequiredResources, SurfaceKey, SourceKey
from landweaverserver.render.color_ramp import ColorRamp
from landweaverserver.render.noise_engine import NoiseEngine
from landweaverserver.render.render_config import RenderConfig
from landweaverserver.render.surface_library import SURFACE_PROVIDER_REGISTRY, MODIFIER_REGISTRY, \
    SurfaceContext
import numpy as np
from rasterio.windows import Window

# surface_engine.py
EXPECTED_BANDS = 3
OPAQUE_ALPHA: Final[int] = 255
LOGGER = logging.getLogger(__name__)

def strip_alpha_or_fail(colors: np.ndarray, *, context: str) -> np.ndarray:
    """Normalize a ramp color table to RGB."""
    if colors.ndim != 2 or colors.shape[1] not in (3, 4):
        raise JobError(
            f"{context}: expected colors shaped (N,3) or (N,4), got {colors.shape}."
        )

    rgb = colors[:, :3]

    if colors.shape[1] == 3:
        return rgb

    alpha = colors[:, 3]

    # ColorRamp may represent an RGB-only ramp as RGBA with alpha=None.
    missing_alpha = np.array([value is None for value in alpha])

    if np.all(missing_alpha):
        return rgb

    if np.any(missing_alpha):
        bad_idx = np.where(missing_alpha)[0][0]
        raise JobError(
            f"{context}: missing alpha at row {bad_idx}. "
            "Alpha must either be omitted for the entire ramp or specified for every row."
        )

    try:
        alpha_i = np.round(np.asarray(alpha, dtype=float)).astype(
            "int64",
            copy=False,
        )
    except (TypeError, ValueError) as exc:
        raise JobError(
            f"{context}: alpha column contains a non-numeric value."
        ) from exc

    if np.any(alpha_i != OPAQUE_ALPHA):
        bad_idx = np.where(alpha_i != OPAQUE_ALPHA)[0][0]
        raise JobError(
            f"{context}: non-opaque alpha at row {bad_idx} "
            f"(value={alpha_i[bad_idx]}). Surfaces must be RGB; "
            "move opacity into factors."
        )

    return rgb

class FastRamp:
    """Evaluate a color ramp through a precomputed RGB lookup table.

    Construction samples a linear interpolator into a uint8 table. Calls map
    input values to integer table indices and clip them to the available domain.
    This trades exact per-pixel interpolation for inexpensive array lookup.

    Args:
        x_coords: Ramp sample coordinates defining the input domain.
        colors: Color values associated with the coordinates.
        lut_size: Number of lookup table samples.
    """
    def __init__(self, x_coords: np.ndarray, colors: np.ndarray, lut_size: int = 1024):
        # 1. Store domain for normalization (needed to map meters to LUT index)
        self.x = x_coords
        self.u_min = float(x_coords[0])
        self.u_max = float(x_coords[-1])
        self.range = self.u_max - self.u_min if self.u_max != self.u_min else 1.0

        # 2. BAKE THE LUT: Use Scipy ONCE right now to create the fast array
        from scipy.interpolate import interp1d
        f_temp = interp1d(x_coords, colors, axis=0, fill_value="extrapolate", kind="linear")

        # Create 1024 points covering the range from u_min to u_max
        lut_x = np.linspace(self.u_min, self.u_max, lut_size)
        self.lut = f_temp(lut_x).clip(0, 255).astype(np.uint8)
        self.lut_size_m1 = lut_size - 1

    def __call__(self, data: np.ndarray) -> np.ndarray:
        # 1. Map input (e.g., meters) to 0.0-1.0 range
        """Map raster values to precomputed ramp colors.

        Args:
            data: Array of values in the ramp's input units.

        Returns:
            Color array with the input geometry and a trailing color dimension.
        """
        t = (data - self.u_min) / self.range

        # 2. Map 0.0-1.0 to integer indices [0 ... 1023]
        indices = (t * self.lut_size_m1).astype(np.int32)

        # 3. Clip ensures we handle values outside the original elevation range
        np.clip(indices, 0, self.lut_size_m1, out=indices)

        # 4. Near-instant memory lookup
        return np.take(self.lut, indices, axis=0)


class SurfaceEngine:
    """Prepare and execute surface providers and color modifiers.

    The engine caches ramp lookup tables, baked RGB vectors and modifier plans.
    Stable surface-specific offsets decorrelate procedural textures. The
    configure_surface method prepares resources before generate_surfaces uses
    them for each tile.

    Args:
        cfg: Render configuration defining surfaces and modifiers.
    """
    def __init__(self, cfg: RenderConfig):
        self.cfg = cfg
        self.target_shape = None

        # Runtime registry of surface generators (Ramps, Themes, etc.)
        # Logic: Input(2D Data) -> Output(3D RGB)
        self.surfaces: Dict[SurfaceKey, Callable[[np.ndarray], np.ndarray]] = {}
        self.color_relief_paths: Dict[str, Path] = {}
        self._modifier_cache: Dict[str, np.ndarray] = {}

        # Load registry from settings
        self.spec_registry = {s.key: s for s in cfg.surfaces}

        # --- DETERMINISTIC OFFSET CACHE ---
        # We calculate this once. Every worker process can use these to offset random effects
        self._offset_cache: Dict[SurfaceKey, int] = {}
        for skey in self.spec_registry.keys():
            seed_bytes = skey.encode('utf-8')
            stable_hash = hashlib.md5(seed_bytes).hexdigest()
            self._offset_cache[skey] = int(stable_hash[:8], 16) % 1000

    def generate_surfaces(
            self, data_2d: dict, masks_2d: dict, factors_2d: dict, style_engine: Any,
            surface_inputs: Iterable[SurfaceKey], noises: NoiseEngine, window: Window,
            anchor_key: SourceKey
    ) -> Dict[SurfaceKey, np.ndarray]:
        """Synthesize required RGB surfaces for the current compute window.

        Resolve each requested surface provider, generate its RGB array, apply its
        prepared modifier plan and verify the output geometry against the anchor.

        Args:
            data_2d: Source raster arrays keyed by source ID.
            masks_2d: Source validity masks.
            factors_2d: Previously computed factor arrays.
            style_engine: Theme engine used by categorical surface providers.
            surface_inputs: Required surface IDs for the job.
            noises: Noise provider registry.
            window: Compute window used to sample spatial noise.
            anchor_key: Source ID defining target dimensions.

        Returns:
            Surface arrays keyed by ID, each shaped (H, W, 3).

        Raises:
            JobError: If a required surface, provider or modifier resource is missing.
            RuntimeError: If the anchor or output geometry violates the contract.
        """
        # Establish master geometry from the anchor
        anchor_data = data_2d.get(anchor_key)
        if anchor_data is None:
            raise RuntimeError(
                f"SurfaceEngine upstream contract violation: anchor '{anchor_key}' "
                "is missing from data_2d."
            )

        target_h, target_w = anchor_data.shape[:2]
        self.target_shape = (target_h, target_w)

        ctx = SurfaceContext(cfg=self.cfg, noises=noises, window=window, surfaces=self.surfaces,
                             target_shape=self.target_shape)

        rendered_surfaces = {}
        for srf_key in surface_inputs:
            spec = self.spec_registry.get(srf_key)
            if spec is None:
                available = list(self.spec_registry.keys())
                raise JobError(
                    f"Required surface '{srf_key}' is not defined. "
                    f"Available surfaces: {available}"
                )

            provider_fn = SURFACE_PROVIDER_REGISTRY.get(spec.op)
            if not provider_fn:
                available = list(SURFACE_PROVIDER_REGISTRY.keys())
                raise JobError(
                    f"Surface '{srf_key}' requests unknown provider '{spec.op}'. "
                    f"Available providers: {available}"
                )

            try:
                # --- STAGE 1: SYNTHESIS ---
                # Generate the base RGB block from the provider (Ramp/Theme/etc)
                block = provider_fn(ctx, spec, data_2d, masks_2d, factors_2d, style_engine)

                # --- STAGE 2: MODIFICATION ---
                # Apply procedural textures if defined in config
                if spec.modifiers:
                    block = self._apply_modifiers(srf_key, spec, block, noises, window)

                # Validation and storage
                if block.shape != (target_h, target_w, 3):
                    raise RuntimeError(
                        f"Surface '{srf_key}' violated the storage contract: "
                        f"expected ({target_h}, {target_w}, 3), got {block.shape}."
                    )

                rendered_surfaces[srf_key] = block

            except JobError as exc:
                # Add surface context while preserving the job-scoped classification.
                raise JobError(f"Surface '{srf_key}': {exc}") from exc
            except Exception:
                # Unexpected programming/infrastructure failures retain their
                # original type so the pipeline routes them to the fatal path.
                raise

        return rendered_surfaces

    @staticmethod
    def get_color_relief_paths(
            cfg: "RenderConfig", resources: "RequiredResources", ) -> Dict[str, Path]:
        """Resolve required ramp surfaces through their explicit file references.

        There is no surface-name lookup and no primary-surface fallback.
        File existence is verified before the job starts rendering tiles.
        """
        paths: Dict[str, Path] = {}
        for surface_key in sorted(resources.surface_inputs):
            spec = cfg.get_surface_spec(surface_key)
            if spec is None:
                raise JobError(f"Required surface '{surface_key}' is not defined.")
            if spec.op != "ramp":
                continue
            if not spec.color_ramp:
                raise JobError(
                    f"Surface '{surface_key}' uses 'ramp' but has no color_ramp reference."
                )
            paths[surface_key] = cfg.resolve_file(
                spec.color_ramp,
                used_by=f"surface '{surface_key}' color_ramp",
                require_exists=True,
            )
        return paths

    def load_surface_ramps(self, resources: RequiredResources) -> None:
        """Load configured surface ramp files and build their lookup tables."""
        ramp_map = self.get_color_relief_paths(self.cfg, resources, )

        self.color_relief_paths.clear()
        self.surfaces.clear()

        for surface_key, path in ramp_map.items():
            if not path.exists():
                raise JobError(
                    f"Ramp file for surface '{surface_key}' was not found at {path}."
                )

            elevations, colors = ColorRamp.parse_ramp(str(path))
            colors_rgb = strip_alpha_or_fail(colors, context=f"surface ramp {surface_key}", )

            self.surfaces[surface_key] = FastRamp(elevations, colors_rgb, )
            self.color_relief_paths[surface_key] = path

    @staticmethod
    def get_ramp_hash(cfg: RenderConfig, resources: RequiredResources) -> str:
        """Fingerprint required ramp paths and modification timestamps.

        JobResolver uses this deterministic fingerprint to detect changed ramp
        assets. The hash covers sorted surface IDs, resolved paths and nanosecond
        modification timestamps, not the file contents.

        Args:
            cfg: Render configuration containing ramp references.
            resources: Required resources for the job.

        Returns:
            Hexadecimal MD5 fingerprint.
        """
        import hashlib

        # Call discovery module
        ramp_map = SurfaceEngine.get_color_relief_paths(cfg, resources)

        # Collect paths and mtimes
        # We sort by key to ensure the hash is deterministic
        hash_parts = []
        for skey in sorted(ramp_map.keys()):
            path = ramp_map[skey].resolve()
            mtime = path.stat().st_mtime_ns
            hash_parts.append(f"{skey}:{path}:{mtime}")

        return hashlib.md5("|".join(hash_parts).encode("utf-8")).hexdigest()

    def configure_surface(self, resources: RequiredResources, output_dir: Optional[str] = None):
        """Prepare ramp lookup tables and modifier dispatch plans.

        Bake nonzero RGB shift vectors once, then resolve modifier callables in
        configured order. Zero-strength modifiers are omitted. Missing profiles or
        missing baked vectors are logged and skipped; unknown active operations
        raise JobError. Noise providers are resolved during tile execution.

        Args:
            resources: Resolved job resource requirements.
            output_dir: Optional output directory argument; unused here.
        """
        self.load_surface_ramps(resources)
        self._modifier_cache.clear()

        # 1. Bake vectors for active profiles
        # We assume self.cfg.modifiers now maps to profiles that include 'effect'
        for p_id, profile in self.cfg.modifiers.items():
            if profile.max_rgb_shift > 0:
                self._modifier_cache[p_id] = np.array(profile.rgb_shift_vector,
                                                      dtype="float32") * profile.max_rgb_shift

        # 2. Build the Execution Plan for every surface
        self._modifier_plans = {}
        for s_key, spec in self.spec_registry.items():
            plan = []

            # SCHEMA V2: spec.modifiers is now a list of profile IDs (strings)
            # Example: modifiers: ["forest_mod", "arid_mod"]
            for p_id in spec.modifiers:
                # Handle both string references and potential dict overrides
                if isinstance(p_id, dict):
                    profile_name = p_id.get("profile")
                    noise_override = p_id.get("noise_id")
                else:
                    profile_name = p_id
                    noise_override = None

                profile = self.cfg.modifiers.get(profile_name)
                baked_vec = self._modifier_cache.get(profile_name)

                if profile is None:
                    LOGGER.error(
                        "Surface modifier omitted: surface=%r profile=%r "
                        "reason=modifier profile not found",
                        s_key, profile_name,
                    )
                    continue
                if baked_vec is None and profile.max_rgb_shift > 0:
                    LOGGER.error(
                        "Surface modifier omitted: surface=%r profile=%r "
                        "reason=nonzero RGB shift has no baked vector",
                        s_key, profile_name,
                    )
                    continue

                # Zero shift is an intentional no-op.
                if profile.max_rgb_shift > 0 and baked_vec is not None:
                    modifier_op = profile.op
                    mod_fn = MODIFIER_REGISTRY.get(modifier_op)

                    if not mod_fn:
                        raise JobError(
                            f"Surface '{s_key}' modifier profile '{profile_name}' "
                            f"references unknown modifier op '{modifier_op}'."
                        )

                    # Pre-resolve everything into the execution plan
                    plan.append((mod_fn,  # The algorithm (color_mottle, etc)
                                 profile,  # The profile data
                                 baked_vec,  # Pre-multiplied intensity/vector
                                 noise_override  # Optional noise override
                                 ))

            if plan:
                self._modifier_plans[s_key] = plan

    def _apply_modifiers(
            self, srf_key: SurfaceKey, spec: Any, img_block: np.ndarray, noises: NoiseEngine,
            window: Window
    ) -> np.ndarray:
        # 1. Zero-overhead lookup
        plan = self._modifier_plans.get(srf_key)
        if not plan:
            return img_block

        offset = self._offset_cache.get(srf_key, 0)

        # 2. Iterate the pre-resolved plan
        for mod_fn, profile, baked_vector, noise_id_override in plan:
            nid = noise_id_override or profile.shift_noise_id
            noise_provider = noises.get(nid)

            if noise_provider is None:
                profile_name = getattr(profile, "name", None) or "<unknown>"
                raise JobError(
                    f"Surface '{srf_key}' modifier '{profile_name}' references "
                    f"unknown noise profile '{nid}'."
                )

            noise_2d = noise_provider.window_noise(window, row_off=offset, col_off=offset)

            # Library execution
            img_block = mod_fn(img_block, noise_2d[..., np.newaxis], profile, baked_vector)

        return img_block

