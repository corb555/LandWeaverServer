from typing import Dict, List, Any, Optional

from landweaverserver.common.errors import JobError
from landweaverserver.common.keys import SurfaceKey, BlendSpec
from landweaverserver.render.compositing_library import COMPOSITING_REGISTRY
import numpy as np
from landweaverserver.render.utils import print_once
from landweaverserver.render.pixel_trace import PixelTrace

DEBUG = False


# compositing_engine.py
class CompositingEngine:
    """Orchestrates the sequential blending of surfaces and factors.

    This engine executes the 'Blend pipeline' — a list of specified operations
    (Ops) that combine RGB color surfaces with alpha factors.
    """

    def __init__(self):
        """
        Args:
        """
        # self.tmr = timer
        self.target_shape = None  # (H, W) locked during first step

    def run_pipeline(
            self, surfaces: Dict[SurfaceKey, np.ndarray], factors: Dict[str, np.ndarray],
            pipeline: List[BlendSpec], *, trace: PixelTrace | None = None,
    ) -> np.ndarray:
        """Executes the compositing pipeline for a single tile.

        Args:
            surfaces: Dictionary of synthesized RGB arrays (H, W, 3).
            factors: Dictionary of alpha masks (H, W, 1).
            pipeline: List of BlendSpecs defining the logic chain.
            trace: Optional collector belonging to the target tile.

        Returns:
            A (3, H, W) uint8 array ready for the GeoTIFF writer.
        """
        if not surfaces:
            raise JobError("Compositing pipeline has no surfaces to blend.")

        # All surfaces in this tile must share the same resolution.
        first_surf = next(iter(surfaces.values()))
        self.target_shape = first_surf.shape[:2]

        active_surfaces = dict(surfaces)
        buffers: Dict[str, np.ndarray] = {}

        #  EXECUTE PIPELINE STEPS
        for i, step in enumerate(pipeline):
            if not step.enabled:
                continue

            # Resolve the operator logic from the library registry
            operator = COMPOSITING_REGISTRY.get(step.op)
            if not operator:
                available = ", ".join(sorted(COMPOSITING_REGISTRY.keys()))
                raise JobError(
                    f"Compositing step {i} requests unknown op '{step.op}'. "
                    f"Available ops: {available}"
                )

            # PREPARE THE SIGNAL - Fetch and apply signal shaping (Scale/Bias/Contrast)
            factor = self._condition_factor(step, factors, i)

            self._debug_step("before", i, step, surfaces=active_surfaces, buffers=buffers,
                factor=factor)

            if trace is not None:
                trace.capture_inputs(step, active_surfaces)

            # DISPATCH TO COMPOSITING LIBRARY
            try:
                operator.func(
                    buffers=buffers,
                    surfaces=active_surfaces,
                    factors=factors,
                    factor=factor,
                    spec=step,
                    ctx=self,
                )
            except JobError as exc:
                raise JobError(
                    f"Compositing step {i} ({step.op}): {exc}"
                ) from exc
            except Exception:
                # Unexpected programming/infrastructure failures retain their
                # original type so the pipeline routes them to the fatal path.
                raise

            self._debug_step("after", i, step, surfaces=active_surfaces, buffers=buffers,
                factor=factor)

            # Once we have output the buffer we are done!
            if step.op == "output_buffer":
                print_once(f"output_buffer", f"DONE.  output_buffer {step.desc}")
                break

            if trace is not None:
                trace.capture_step(step, active_surfaces, buffers, factor)

        # 5. FINALIZE FOR STORAGE
        # Extract the buffer designated by the 'output_buffer' op
        final_img = buffers.get("__final_output__")

        if final_img is None:
            raise JobError(
                "Compositing pipeline produced no output. Ensure an enabled "
                "'output_buffer' step is configured."
            )

        # ENGINE CONTRACT: Final conversion from (H, W, 3) float -> (3, H, W) uint8
        # We round and clip to prevent integer wrapping/overflow in the writer.
        output = np.round(final_img.transpose(2, 0, 1)).clip(0, 255).astype("uint8")

        if trace is not None:
            trace.finish(step, output)

        print_once("pipeline:final_output", "[Compositing FINAL]\n"
                                            f"  {_array_summary('final_img_hwc', final_img)}\n"
                                            f"  {_array_summary('output_chw', output)}", )
        return output

    @staticmethod
    def _condition_factor(spec: BlendSpec, factors: dict, step_idx: int) -> Optional[np.ndarray]:
        """Applies signal shaping math to the semantic factor."""
        if not spec.factor:
            return None

        factor = factors.get(spec.factor)
        if factor is None:
            available = list(factors.keys())
            raise JobError(
                f"Compositing step {step_idx} requires factor '{spec.factor}', "
                f"but it is unavailable. Available factors: {available}"
            )

        # Enforce Firewall Standard (H, W, 1)
        if factor.ndim == 2:
            factor = factor[..., np.newaxis]

        # A. SCALE: Multiply intensity
        if spec.scale != 1.0:
            factor = factor * spec.scale

        # B. BIAS: Slide presence (and clip to protect range)
        if spec.bias != 0.0:
            factor = np.clip(factor + spec.bias, 0.0, 1.0)

        # C. CONTRAST: Sharpen gradients around the 0.5 pivot point
        if spec.contrast != 0.0:
            gain = 1.0 + (spec.contrast * 10.0)
            factor = np.clip((factor - 0.5) * gain + 0.5, 0.0, 1.0)

        return factor

    @staticmethod
    def _debug_step(
            phase: str, index: int, step: BlendSpec, *, surfaces: Dict[SurfaceKey, np.ndarray],
            buffers: Dict[str, np.ndarray], factor: Optional[np.ndarray] = None, ) -> None:
        """Emit one-time state telemetry for a compositing pipeline step."""
        if not DEBUG:
            return

        step_name = getattr(step, "name", None) or getattr(step, "desc", None) or step.op
        key = f"pipeline:{index}:{step.op}:{step_name}:{phase}"
        lines = [f"[Compositing {phase.upper()}] step={index} "
                 f"op={step.op} name={step_name!r}"]

        if phase == "before":
            for surface_key in step.input_surfaces or []:
                lines.append(
                    "  " + _array_summary(f"surface[{surface_key}]", surfaces.get(surface_key), ))

            if step.factor:
                lines.append("  " + _array_summary(f"factor[{step.factor}]", factor))

            if step.buffer:
                lines.append(
                    "  " + _array_summary(f"buffer[{step.buffer}]", buffers.get(step.buffer), ))
        else:
            if buffers:
                for buffer_name, buffer in buffers.items():
                    lines.append("  " + _array_summary(f"buffer[{buffer_name}]", buffer))
            else:
                lines.append("  buffers: none")

        print_once(key, "\n".join(lines))

    @staticmethod
    def _log_pipeline_error(e: Exception, index: int, spec: Any, buffers: dict) -> None:
        """Emit a high-fidelity diagnostic report for manual debugging.

        Lifecycle error routing is intentionally handled by the pipeline worker
        boundary, not by this engine.
        """
        print(f"❌ BLEND PIPELINE ERROR")
        print(f"   (See xx_describe.md for full logic chain)")

        print(f"Error:        {e}")
        print(f"Step Index:   {index}")
        print(f"Operation:    {spec.op}")
        print(f"Description:  {spec.desc}")
        print(f"-" * 40)

        # Signal telemetry
        print(f"Factor:       {spec.factor or 'None'}")
        print(f"Signal:       Scale={spec.scale} | Bias={spec.bias} | Contrast={spec.contrast}")

        # Input Surface resolution
        srf_keys = ", ".join(
            [str(srf.value) if hasattr(srf, 'value') else str(srf) for srf in spec.input_surfaces])
        print(f"Surfaces In:  {srf_keys or 'None'}")

        # Target resolution (Output Surface vs Buffer)
        target = getattr(spec, 'output_surface', getattr(spec, 'buffer', 'N/A'))
        target_val = target.value if hasattr(target, 'value') else target
        print(f"Target:       {target_val}")

        # Environment State
        print(f"Active Buffers: {list(buffers.keys())}")
        print("-" * 60 + "\n")


def _array_summary(name: str, array: np.ndarray | None) -> str:
    """Return a compact diagnostic summary for a render array."""
    if array is None:
        return f"{name}=None"

    arr = np.asarray(array)
    if arr.size == 0:
        return f"{name}: shape={arr.shape}, dtype={arr.dtype}, empty"

    finite = np.isfinite(arr)
    if not np.any(finite):
        return f"{name}: shape={arr.shape}, dtype={arr.dtype}, no finite values"

    finite_values = arr[finite]
    summary = (f"{name}: shape={arr.shape}, dtype={arr.dtype}, "
               f"min={finite_values.min():.3f}, max={finite_values.max():.3f}")

    if arr.ndim == 3 and arr.shape[-1] in (1, 3, 4):
        channel_means = np.nanmean(arr, axis=(0, 1))
        summary += f", mean={np.array2string(channel_means, precision=3)}"
    else:
        summary += f", mean={finite_values.mean():.3f}"

    return summary
