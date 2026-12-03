"""Resolve the runtime resources required by a render job."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Iterable, Set, TYPE_CHECKING

from landweaverserver.common.keys import (FactorSpec, FileKey, PipelineRequirements,
                                          RequiredResources, SourceKey, SurfaceSpec, )

if TYPE_CHECKING:
    from landweaverserver.render.render_config import RenderConfig
    from landweaverserver.render.input_manifest import InputManifest


def derive_pipeline_requirements(
        *, pipeline: Iterable[Any], surface_specs: Iterable[SurfaceSpec],
        factor_specs: Iterable[FactorSpec], ) -> PipelineRequirements:
    """Determine the factors and input surfaces required by the active pipeline."""
    required_factor_names: Set[str] = set()
    required_surface_keys: Set[Any] = set()
    produced_surface_keys: Set[Any] = set()

    surface_specs_by_key = {surface_spec.key: surface_spec for surface_spec in surface_specs}

    factor_specs_by_name = {factor_spec.name: factor_spec for factor_spec in factor_specs}

    active_steps = [pipeline_step for pipeline_step in pipeline if pipeline_step.enabled]

    # Gather dependencies named directly by pipeline steps.
    for pipeline_step in active_steps:
        if pipeline_step.factor:
            required_factor_names.add(pipeline_step.factor)

        if pipeline_step.output_surface:
            produced_surface_keys.add(pipeline_step.output_surface)

        required_surface_keys.update(pipeline_step.input_surfaces or [])

    # Recursively expand dependencies declared by surfaces and factors.
    processed_surface_keys: Set[Any] = set()
    processed_factor_names: Set[str] = set()

    while True:
        new_surface_keys = required_surface_keys - processed_surface_keys
        new_factor_names = required_factor_names - processed_factor_names

        if not new_surface_keys and not new_factor_names:
            break

        for surface_key in new_surface_keys:
            surface_spec = surface_specs_by_key.get(surface_key)

            if surface_spec is not None:
                if surface_spec.input_factor:
                    required_factor_names.add(surface_spec.input_factor)

                required_factor_names.update(surface_spec.required_factors)

            processed_surface_keys.add(surface_key)

        for factor_name in new_factor_names:
            factor_spec = factor_specs_by_name.get(factor_name)

            if factor_spec is not None:
                required_factor_names.update(factor_spec.required_factors)

            processed_factor_names.add(factor_name)

    return PipelineRequirements(factor_names=required_factor_names,
                                surface_inputs=required_surface_keys - produced_surface_keys, )


def derive_resources(
        *, render_cfg: "RenderConfig", build_dir: Path, region: str,
        build_manifest: "InputManifest | None" = None, ) -> RequiredResources:
    """Determine and resolve every resource required by one render job."""
    # The render configuration, not the optional request field, selects the mode.
    # Validate even for jobs without required raster sources.
    if render_cfg.uses_manifest and build_manifest is None:
        raise ValueError("Manifest mode requires a loaded LiteBuild manifest.")
    if not render_cfg.uses_manifest and build_manifest is not None:
        raise ValueError("Standalone source mode does not accept a LiteBuild manifest.")

    pipeline_requirements = derive_pipeline_requirements(pipeline=render_cfg.pipeline,
                                                         surface_specs=render_cfg.surfaces,
                                                         factor_specs=render_cfg.factors, )

    factor_specs_by_name = {factor_spec.name: factor_spec for factor_spec in render_cfg.factors}

    surface_specs_by_key = {surface_spec.key: surface_spec for surface_spec in render_cfg.surfaces}

    required_sources: Set[SourceKey] = set()
    required_files: Set[FileKey] = {FileKey.RAMPS_YML}
    required_noise_ids: Set[str] = set()

    # Theme composition is outside the ordinary factor graph.
    theme_composite = getattr(render_cfg, "theme_composite", {}) or {}
    required_sources.update(theme_composite.get("sources", []))

    # Gather dependencies from required factors.
    for factor_name in pipeline_requirements.factor_names:
        factor_spec = factor_specs_by_name.get(factor_name)
        if factor_spec is None:
            continue

        required_sources.update(factor_spec.sources)

        if factor_spec.noise_id:
            required_noise_ids.add(factor_spec.noise_id)
        if factor_spec.op == "density":
            noise_ids = [factor_spec.params["noise_id"]]
            if "micro_noise_id" in factor_spec.params:
                noise_ids.append(factor_spec.params["micro_noise_id"])
            for noise_id in noise_ids:
                if noise_id not in render_cfg.noises:
                    raise ValueError(f"Density factor '{factor_name}' requires configured noise profile '{noise_id}'.")
                required_noise_ids.add(noise_id)

    # Theme refinement and styling may require additional noise profiles.
    theme_factors = getattr(render_cfg, "theme_factors", {}) or {}

    for theme_factor in theme_factors.values():
        for noise_field in ("noise_id", "surface_noise_id"):
            noise_id = theme_factor.get(noise_field)

            if noise_id and noise_id != "none":
                required_noise_ids.add(noise_id)

    # Gather dependencies from required surfaces.
    for surface_key in pipeline_requirements.surface_inputs:
        surface_spec = surface_specs_by_key.get(surface_key)
        if surface_spec is None:
            continue

        if surface_spec.source:
            required_sources.add(surface_spec.source)

        if surface_spec.files:
            required_files.update(surface_spec.files)

        for modifier_id in surface_spec.modifiers:
            modifier_spec = render_cfg.modifiers.get(modifier_id)

            if modifier_spec is None:
                raise ValueError(f"Surface modifier profile '{modifier_id}' was not found.")

            if modifier_spec.noise_id:
                required_noise_ids.add(modifier_spec.noise_id)

    required_noise_profiles = {noise_id: render_cfg.noises[noise_id] for noise_id in
                               required_noise_ids if noise_id in render_cfg.noises}

    resolved_source_paths = {
        source_key: _resolve_source_path(render_cfg=render_cfg, source_key=source_key,
                                         build_dir=build_dir, region=region,
                                          build_manifest=build_manifest, ) for source_key in
        required_sources}

    configured_anchor = _config_value(render_cfg, "anchor")
    anchor_key = configured_anchor

    return RequiredResources(sources=resolved_source_paths, files=required_files,
                             anchor_key=anchor_key, noise_profiles=required_noise_profiles,
                             factor_inputs=pipeline_requirements.factor_names,
                             surface_inputs=pipeline_requirements.surface_inputs,
                             primary_surface=None, )


def _resolve_source_path(
        *, render_cfg: "RenderConfig", source_key: SourceKey, build_dir: Path,
        region: str, build_manifest: "InputManifest | None" = None, ) -> Path:
    """Delegate to RenderConfig's canonical source path resolver."""
    source_name = getattr(source_key, "value", source_key)
    return render_cfg.resolve_source(
        str(source_name), build_dir=build_dir, region=region,
        used_by="render resource resolver", build_manifest=build_manifest,
    )



def _config_value(render_cfg: "RenderConfig", key: str) -> Any:
    """Read one top-level value from either config-document or legacy runtime storage."""
    if hasattr(render_cfg, "data"):
        return render_cfg.data.get(key)

    raw_defs = getattr(render_cfg, "raw_defs", {})
    return raw_defs.get(key)
