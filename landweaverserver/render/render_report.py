from __future__ import annotations

from typing import Any, Dict, List

from landweaverserver.render.utils import GenMarkdown


# render_report.py
class RenderConfigError(ValueError):
    """Raised when the render configuration is logically invalid or missing files."""
    pass


# =============================================================================
# 1.  VALIDATION ENGINE
# =============================================================================

def validate_configuration(config_dict: Dict[str, Any]) -> List[str]:
    """
    Performs a logical audit of the compositing sequence using a raw dictionary.
    This can be used by the Editor on in-memory data, or the Server on loaded YAML.
    Ignores any item with `hidden: True`.
    """
    errors = []

    # 1. Extract active (non-hidden) resources
    surfaces = {k: v for k, v in config_dict.get("surfaces", {}).items() if not v.get("hidden")}
    factors = {k: v for k, v in config_dict.get("factors", {}).items() if not v.get("hidden")}
    noises = {k: v for k, v in config_dict.get("noise_profiles", {}).items() if not v.get("hidden")}
    modifiers = {k: v for k, v in config_dict.get("modifiers", {}).items() if not v.get("hidden")}
    theme_render = config_dict.get("theme_render", {})

    pipeline = [step for step in config_dict.get("pipeline", []) if not step.get("hidden")]

    # 2. Track simulated state
    sim_surfaces = set(surfaces.keys())
    sim_factors = set(factors.keys())
    sim_buffers = {"canvas"}  # Default buffer

    # 3. PIPELINE LOOP
    for i, step in enumerate(pipeline):
        # Even if not hidden, it might be disabled by the user
        if not step.get("enabled", True):
            continue

        step_op = step.get("op", "unknown")

        # A. Check Input Surfaces
        for sname in step.get("input_surfaces", []):
            if sname not in sim_surfaces and sname not in sim_buffers:
                errors.append(f"Pipeline Step {i} ({step_op}): Surface/Buffer '{sname}' not found.")

        # B. Check Factor Dependency
        fname = step.get("factor")
        if fname and fname not in sim_factors:
            errors.append(f"Pipeline Step {i} ({step_op}): Factor '{fname}' is not defined.")

        # C. Check Buffer Sequence
        buf = step.get("buffer")
        if step_op not in ["create_buffer"] and buf:
            if buf not in sim_buffers:
                errors.append(f"Pipeline Step {i} ({step_op}): Buffer '{buf}' used before "
                              f"initialization via 'create_buffer'. Available = "
                              f"{list(sim_buffers)}")

        # D. Update Simulated State
        if step_op == "create_buffer" and buf:
            sim_buffers.add(buf)
        out_surf = step.get("output_surface")
        if out_surf:
            sim_surfaces.add(out_surf)

    # 4. NOISE INTEGRITY CHECKS
    # Theme Categories
    for label, cat in theme_render.get("categories", {}).items():
        if isinstance(cat, dict):
            n_id = cat.get("noise_id")
            if n_id and str(n_id).lower() != "none" and n_id not in noises:
                errors.append(f"Theme Error: Category '{label}' references unknown noise '{n_id}'")

    # Surface Modifiers
    for mid, mprof in modifiers.items():
        n_id = mprof.get("noise_id")
        if n_id and str(n_id).lower() != "none" and n_id not in noises:
            errors.append(f"Modifier Error: '{mid}' references unknown noise '{n_id}'")

    # Factors
    for fname, f_data in factors.items():
        n_id = f_data.get("noise_id")
        if n_id and str(n_id).lower() != "none" and n_id not in noises:
            errors.append(f"Factor Error: '{fname}' references unknown noise '{n_id}'")

    return errors


def generate_render_report(config_dict: Dict[str, Any], errors: List[str]) -> str:
    """Generates  a detailed description of the render settings and pipeline in Markdown."""
    md = GenMarkdown()
    md.header("Land Weaver Render Settings", 1)

    anchor = config_dict.get("anchor", "None")
    md.bullet(f"{md.bold('Anchor:')} `{anchor}` (Spatial Reference)")

    md.header("Warnings & Errors", 2)
    if errors:
        for err in errors:
            md.bullet(f"⚠️ {err}")
    md.text("---")

    md.header("1. Compositing Sequence", 2)
    pipeline = [s for s in config_dict.get("pipeline", []) if not s.get("hidden")]

    for i, step in enumerate(pipeline):
        if not step.get("enabled", True):
            continue

        target = step.get("output_surface") or step.get("buffer")
        desc = step.get("desc", "No description")
        op = step.get("op", "unknown")

        md.header(f"Step {i}) [{target}] {desc}", 3)
        md.bullet(f"{md.bold('Op:')} `{op}`")

        if step.get("factor"):
            md.bullet(f"{md.bold('Factor:')} `{step.get('factor')}`")

    return md.render()
