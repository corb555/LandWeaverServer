from dataclasses import dataclass
from types import SimpleNamespace
from typing import Protocol, Callable, Mapping, Any, List

from landweaverserver.common.errors import JobError
from landweaverserver.render.factor_library import FACTOR_REGISTRY
from landweaverserver.render.render_config import RenderConfig
from landweaverserver.render.theme_engine import ThemeEngine
from landweaverserver.render.utils import print_once
import numpy as np
from rasterio.windows import Window


# factor_engine.py

class FactorContext(Protocol):
    render_cfg: RenderConfig


# TODO generate error if hillshade input is not uint8

FactorFn = Callable[[dict, dict, str, FactorContext], np.ndarray]


@dataclass(frozen=True, slots=True)
class FactorRegistry:
    """Maps factor  ids to implementations."""
    fns: Mapping[str, FactorFn]

    def get(self, factor_op: str) -> FactorFn:
        key = (factor_op or "").strip()
        if not key:
            raise JobError("Factor op is empty.")
        fn = self.fns.get(key)
        if fn is None:
            available = ", ".join(sorted(self.fns.keys()))
            raise JobError(
                f"Unknown factor op '{factor_op}' in factor specs. "
                f"Available: {available}"
            )
        return fn


class FactorEngine:
    def __init__(
            self, render_cfg: RenderConfig, themes: Any, noise_registry: Any,
            factor_specs: List[Any], render_resources: Any, timer
    ):
        self.render_cfg = render_cfg
        self.themes = themes
        self.noise_registry = noise_registry
        self.specs = list(factor_specs)
        self.render_resources = render_resources
        self.tmr = timer

        # Resolve compute callables
        self._compiled = []
        for spec in self.specs:
            fn = FACTOR_REGISTRY.get(spec.op)
            if fn is None:
                available = sorted(FACTOR_REGISTRY.keys())

                raise JobError(
                    f"Factor '{spec.name}' requested unknown factor op '{spec.op}'. "
                    f"Available factor ops: {available}"
                )

            self._compiled.append((spec, fn))

    def update_render_context(self, render_cfg: 'RenderConfig', themes: 'ThemeEngine'):
        """ re-binds the engine to the current job's state."""
        self.render_cfg = render_cfg
        self.themes = themes

    def generate_factors(
            self, data_2d: dict, masks_2d: dict, window: Window, anchor_key: Any
    ) -> dict:

        factors = {}

        # 1. ESTABLISH GEOMETRY
        target_h, target_w = data_2d[anchor_key].shape[:2]

        # 2. RESOLVE REQUIREMENTS
        required_factors = self.render_resources.factor_inputs

        # 3. PREPARE SHARED CONTEXT
        # pass the full cfg for global access
        lib_ctx = SimpleNamespace(render_cfg=self.render_cfg, themes=self.themes,
                                  noises=self.noise_registry, window=window, data_2d=data_2d,
                                  masks_2d=masks_2d, factors=factors,
                                  target_shape=(target_h, target_w), anchor_key=anchor_key,
                                  tmr=self.tmr)

        for spec, fn in self._compiled:
            if spec.name not in required_factors:
                continue

            lib_ctx.spec = spec

            try:
                override_target = self.render_cfg.get_global("override_factor")
                if override_target == spec.name:
                    # Override factor for debugging
                    res = np.ones((target_h, target_w, 1), dtype="float32")
                else:
                    # INVOKE LIBRARY
                    res = fn(data_2d, masks_2d, spec.name, lib_ctx)

                if res is None:
                    raise RuntimeError(
                        f"Factor library function '{spec.name}' returned None."
                    )

                # STORAGE CONTRACT: Ensure 3D (H, W, 1)
                if res.ndim == 2:
                    res = res[..., np.newaxis]

                # VALIDATION: Ensure alignment with master tile geometry
                if res.shape != (target_h, target_w, 1):
                    raise RuntimeError(
                        f"Factor '{spec.name}' violated the storage contract: "
                        f"expected ({target_h}, {target_w}, 1), got {res.shape}."
                    )

                factors[spec.name] = res.astype("float32")

            except JobError as exc:
                # Add factor context while preserving the job-scoped classification.
                raise JobError(f"Factor '{spec.name}': {exc}") from exc
            except Exception:
                # Unexpected programming/infrastructure failures must retain their
                # original type so the pipeline routes them to the fatal path.
                raise

        return factors

    def _debug_source_stats(
            self, *, data_2d: dict, masks_2d: dict, source_key: Any, name: str, ) -> None:
        """Print one-time debug stats for a source array (DEM, etc.)."""
        if source_key not in data_2d:
            print_once(f"missing_{name}", f"⚠️  [STATS] {name}: source missing from data_2d")
            return

        arr = data_2d[source_key]
        mask = masks_2d.get(source_key)

        # Handle mask that might be (H,W,1)
        if mask is not None and getattr(mask, "ndim", 0) == 3:
            mask = mask[..., 0]

        a_min = float(np.nanmin(arr))
        a_max = float(np.nanmax(arr))
        a_mean = float(np.nanmean(arr))

        msg = (f"📦 [SOURCE] {name:<8} dtype={arr.dtype} shape={arr.shape} min={a_min:.2f} max="
               f"{a_max:.2f} mean={a_mean:.2f}")

        if mask is not None:
            v_mean = float(np.mean(mask))
            v_zeros = float(np.mean(mask <= 0.0))
            msg += f" | valid_mean={v_mean:.3f} valid_zeros={v_zeros:.3f}"

        print_once(f"source_stats_{name}", msg)
