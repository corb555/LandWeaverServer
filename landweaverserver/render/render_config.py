"""Render-specific configuration document."""

from __future__ import annotations

from copy import deepcopy
import hashlib
import json
from pathlib import Path
from typing import Any, Self, TYPE_CHECKING

from landweaverserver.common.keys import (FactorSpec, NoiseSpec, SourceKey, SourceRndrSpec,
                                          SurfaceModifierSpec, SurfaceSpec, BlendSpec, )
from landweaverserver.common.yml_reader import ConfigLoader, ConfigValidationError, ConfigValidationMessage
from landweaverserver.contract.schema import RENDER_SCHEMA
from landweaverserver.render.config_document import ConfigDocument
from landweaverserver.render.file_resolver import FileResolver
from landweaverserver.render.source_resolver import SourceResolver


if TYPE_CHECKING:
    from landweaverserver.render.input_manifest import InputManifest


class RenderConfig(ConfigDocument):
    """Represent a validated LandWeaver render configuration and runtime state."""

    SECTION_METADATA = {
        "files": {"navigation": "none", "editor": "form", "item_label": ""},
        "sources": {"navigation": "none", "editor": "form", "item_label": ""},
        "manifest": {"navigation": "none", "editor": "yaml", "item_label": ""},
        "surfaces": {"navigation": "items", "editor": "form", "item_label": "surface:"},
        "modifiers": {"navigation": "items", "editor": "form", "item_label": "modifier:"},
        "factors": {"navigation": "items", "editor": "form", "item_label": "factor:"},
        "pipeline": {
            "navigation": "items", "editor": "form", "item_label": "Pipeline Step",
            "item_name_field": "name",
        },
        "source_specs": {"navigation": "none", "editor": "yaml", "item_label": ""},
        "output": {"navigation": "none", "editor": "form", "item_label": ""},
        "noise_profiles": {"navigation": "items", "editor": "form", "item_label": "Noise Profile"},
        "theme_factors": {"navigation": "items", "editor": "form", "item_label": "Theme Factor"},
    }

    @classmethod
    def section_metadata(cls, section_name):
        return cls.SECTION_METADATA.get(section_name, {
            "navigation": "none", "editor": "yaml", "item_label": ""
        }, )

    def __init__(self, config_path: Path, data: dict[str, Any]) -> None:
        super().__init__(config_path=config_path, data=data, schema=RENDER_SCHEMA, )
        self._file_resolver = FileResolver(self.data, self.config_path)
        self._raster_source_resolver = SourceResolver(self.data, self.config_path)
        self._validate_source_mode()
        self._validate_surface_color_ramps()
        self._validate_output()
        self._build_runtime_model()

    @classmethod
    def load(cls, file_path: Path | str) -> Self:
        """Load, validate, and normalize a render configuration."""
        return super().load(file_path=file_path, schema=RENDER_SCHEMA, )

    @classmethod
    def from_data(cls, data: dict[str, Any], *, config_path: Path | str) -> Self:
        """Validate and construct a render configuration without file I/O.

        The input must be a complete parsed YAML mapping. Validation uses the
        same Cerberus schema, normalization, source-mode constraints, and runtime
        construction as :meth:`load`. The caller's mapping (including nested
        containers) is never modified, even when validation fails.

        Args:
            data: Complete, unsaved configuration property tree.
            config_path: Intended configuration filename, used for diagnostics
                and resolution of paths relative to the configuration directory.

        Returns:
            Fully validated render configuration with its runtime model.

        Raises:
            TypeError: If ``data`` is not a mapping.
            ConfigValidationError: If schema or rendering constraints fail.
        """
        if not isinstance(data, dict):
            raise TypeError("RenderConfig.from_data requires a configuration dictionary.")

        path = Path(config_path).expanduser().resolve()
        candidate = deepcopy(data)
        normalized = ConfigLoader(schema=RENDER_SCHEMA).validate(
            candidate, config_path=path, normalize=True,
        )
        return cls._from_loaded_data(
            path, normalized, schema=RENDER_SCHEMA,
        )

    @classmethod
    def _from_loaded_data(
            cls, config_path, data, *, schema, validator_class=None, ):
        return cls(config_path=config_path, data=data, )


    def _validate_output(self) -> None:
        """Reject predictors incompatible with uncompressed output."""
        output = self.data["output"]
        if output["compress"] == "none" and output["predictor"] != 1:
            raise ConfigValidationError(
                "Invalid render output configuration.",
                config_path=self.config_path,
                validation_messages=[ConfigValidationMessage(
                    section="output", location="output.predictor",
                    message="Uncompressed output requires predictor 1.",
                    suggestion="Set predictor to 1 or select lossless compression.",
                )],
            )

    @property
    def output(self) -> dict[str, Any]:
        """Return a copy of the validated GeoTIFF encoding settings.

        Configuration:
            compress: Lossless compression: none, deflate, lzw, or zstd.
                ZSTD requires support in the installed GDAL build.
            predictor: 1 disables prediction; 2 enables horizontal differencing.
                Uncompressed output requires 1.
            bigtiff: BigTIFF creation policy: YES, NO, IF_NEEDED, or IF_SAFER.

        Returns:
            Explicit output encoding settings, independent of raster geometry.
        """
        return dict(self.data["output"])

    def _validate_surface_color_ramps(self) -> None:
        """Validate explicit ramp references for all active surfaces.

        A ramp must name an existing logical key in ``files``. Other surface
        operations may not declare a color ramp. File existence is checked at
        job resource resolution, so the editor can validate unsaved documents.
        """
        configured_files = self.data.get("files", {})
        messages = []
        for surface_key, surface in self.data.get("surfaces", {}).items():
            if surface.get("hidden"):
                continue
            op = surface.get("op")
            ramp_ref = surface.get("color_ramp")
            location = f"surfaces.{surface_key}.color_ramp"
            if op == "ramp":
                if not isinstance(ramp_ref, str) or not ramp_ref.strip():
                    messages.append(ConfigValidationMessage(
                        section="surfaces", location=location,
                        message=f"Ramp surface '{surface_key}' requires 'color_ramp'.",
                        suggestion="Set color_ramp to a key declared under 'files'.",
                    ))
                elif ramp_ref not in configured_files:
                    messages.append(ConfigValidationMessage(
                        section="surfaces", location=location,
                        message=(f"Surface '{surface_key}' references unknown color ramp "
                                 f"'{ramp_ref}' in 'files'."),
                        suggestion=f"Declare 'files.{ramp_ref}' or choose an existing file key.",
                    ))
            elif "color_ramp" in surface:
                messages.append(ConfigValidationMessage(
                    section="surfaces", location=location,
                    message=(f"Surface '{surface_key}' has op '{op}' and cannot "
                             "declare 'color_ramp'."),
                    suggestion="Remove color_ramp from non-ramp surfaces.",
                ))
        if messages:
            raise ConfigValidationError(
                "Invalid surface color ramp configuration.",
                config_path=self.config_path,
                validation_messages=messages,
            )





    def _validate_source_mode(self) -> None:
        """Validate that exactly one raster-source mode is declared."""
        self._raster_source_resolver._validate_source_mode()

    @property
    def uses_manifest(self) -> bool:
        """Whether the configuration uses LiteBuild manifest sources."""
        return self._raster_source_resolver.uses_manifest

    @property
    def manifest_step(self) -> str:
        """Return the configured consuming LiteBuild step."""
        return self._raster_source_resolver.manifest_step

    @property
    def manifest_sources(self) -> list[str]:
        """Return the declared semantic raster source names."""
        return self._raster_source_resolver.manifest_sources

    def _build_runtime_model(self) -> None:
        """Normalize validated YAML into the runtime objects used by the renderer."""
        definitions = self.data

        self.logic = definitions.get("logic", {})
        self.raw_defs = definitions

        self.noises = self._build_noise_specs(definitions)
        self.modifiers = self._build_modifier_specs(definitions)
        self.source_specs = self._build_source_specs(definitions)

        self.theme_composite = definitions.get("theme_composite", {}) or {}
        self.theme_factors = {label: category for label, category in
                              definitions.get("theme_factors", {}).items() if
                              not category.get("hidden")}

        self.factors = self._build_factor_specs(definitions)
        self.surfaces = self._build_surface_specs(definitions)
        self.pipeline = self._build_pipeline_specs(definitions)

        self.theme_render = definitions.get("theme_render", {})
        self.theme_smoothing_specs = definitions.get("theme_smoothing_specs", {}, )

    @staticmethod
    def _build_noise_specs(definitions: dict[str, Any]) -> dict[str, NoiseSpec]:
        noise_specs: dict[str, NoiseSpec] = {}

        for noise_id, noise_data in definitions.get("noise_profiles", {}).items():
            if noise_data.get("hidden"):
                continue

            noise_specs[noise_id] = NoiseSpec(id=noise_id, sigmas=tuple(noise_data["sigmas"]),
                                              weights=tuple(noise_data["weights"]),
                                              stretch=tuple(noise_data.get("stretch", [1.0, 1.0])),
                                              seed_offset=int(noise_data.get("seed_offset", 0)),
                                              desc=noise_data.get("desc", ""), )

        return noise_specs

    @staticmethod
    def _build_modifier_specs(
            definitions: dict[str, Any], ) -> dict[str, SurfaceModifierSpec]:
        modifier_specs: dict[str, SurfaceModifierSpec] = {}

        for modifier_id, modifier_data in definitions.get("modifiers", {}).items():
            if modifier_data.get("hidden"):
                continue

            modifier_specs[modifier_id] = SurfaceModifierSpec(op=modifier_data.get("op", ""),
                                                              max_rgb_shift=float(
                                                                  modifier_data["max_rgb_shift"]),
                                                              rgb_shift_vector=tuple(modifier_data[
                                                                                         "rgb_shift_vector"]),
                                                              shift_noise_id=modifier_data[
                                                                  "shift_noise_id"],
                                                              desc=modifier_data.get("desc", ""),
                                                              shift_mode=modifier_data.get("shift_mode"), )

        return modifier_specs

    @staticmethod
    def _build_source_specs(
            definitions: dict[str, Any], ) -> dict[SourceKey, SourceRndrSpec]:
        source_specs: dict[SourceKey, SourceRndrSpec] = {}

        for source_name, source_data in definitions.get("source_specs", {}).items():
            if source_data.get("hidden"):
                continue

            source_specs[source_name] = SourceRndrSpec(dtype=source_data.get("dtype", "float32"),
                                                       halo_px=int(
                                                           source_data.get("halo_px", 64)), )

        return source_specs

    def _build_factor_specs(
            self, definitions: dict[str, Any], ) -> list[FactorSpec]:
        factor_specs: list[FactorSpec] = []

        yaml_factors = {
            **definitions.get("factors", {}), **definitions.get("factor_specs", {}),
        }

        for factor_name, factor_data in yaml_factors.items():
            if factor_data.get("hidden"):
                continue

            factor_specs.append(FactorSpec(name=factor_name, op=factor_data["op"],
                                           sources=tuple(factor_data.get("sources", [])),
                                           required_factors=tuple(factor_data.get("required_factors", [])),
                                           files=tuple(factor_data.get("files", [])),
                                           categories=factor_data.get("categories", {}),
                                           noise_id=factor_data.get("noise_id"),
                                           params=factor_data.get("params", {}),
                                           desc=factor_data.get("desc", ""), ))

        # Compatibility bridge:
        # theme_composite moved out of the generic factors section in YAML, but
        # the renderer still consumes it through the normal FactorSpec contract.
        if self.theme_composite and not any(
                factor_spec.name == "theme_composite" for factor_spec in factor_specs):
            factor_specs.append(FactorSpec(name="theme_composite", op="theme_composite",
                                           sources=tuple(self.theme_composite.get("sources", [])),
                                           categories={}, noise_id=None, params={},
                                           desc=self.theme_composite.get("desc", ""), ))

        return factor_specs

    @staticmethod
    def _build_surface_specs(
            definitions: dict[str, Any], ) -> list[SurfaceSpec]:
        surface_specs: list[SurfaceSpec] = []

        for surface_name, surface_data in definitions.get("surfaces", {}).items():
            if surface_data.get("hidden"):
                continue

            required_factors = list(surface_data.get("required_factors", []))
            input_factor = surface_data.get("input_factor")

            if input_factor and input_factor not in required_factors:
                required_factors.append(input_factor)

            surface_specs.append(SurfaceSpec(key=surface_name, source=surface_data.get("source"),
                                             input_factor=input_factor,
                                             color_ramp=surface_data.get("color_ramp"),
                                             required_factors=tuple(required_factors),
                                             op=surface_data.get("op"),
                                             modifiers=surface_data.get("modifiers", []),
                                             files=tuple(surface_data.get("files", [])),
                                             desc=surface_data.get("desc", ""), ))

        return surface_specs

    @staticmethod
    def _build_pipeline_specs(
            definitions: dict[str, Any], ) -> list[BlendSpec]:
        pipeline_specs: list[BlendSpec] = []

        for step_index, step_data in enumerate(definitions.get("pipeline", [])):
            if step_data.get("hidden"):
                continue

            pipeline_specs.append(BlendSpec(name=step_data.get("name", ""),
                                            source_index=step_index,
                                            desc=step_data.get("desc", ""),
                                            enabled=bool(step_data.get("enabled", True)),
                                            op=step_data["op"], factor=step_data.get("factor"),
                                            input_surfaces=list(
                                                 step_data.get("input_surfaces", [])),
                                            output_surface=step_data.get("output_surface"),
                                            buffer=step_data.get("buffer", "canvas"),
                                            merge_buffer=step_data.get("merge_buffer"),
                                            bias=float(step_data.get("bias", 0.0)),
                                            scale=float(step_data.get("scale", 1.0)),
                                            contrast=float(step_data.get("contrast", 0.0)),
                                            params=step_data.get("params", {}),
                                            system_params=step_data.get("system_params", {}),
                                            mask_nm=step_data.get("mask_nm"), ))

        return pipeline_specs

    def get_logic(self, key: str) -> dict[str, Any]:
        """Return one renderer logic configuration block."""
        return self.logic.get(key, {})

    def get_spec(
            self, key: SourceKey, default: Any = None, ) -> SourceRndrSpec | Any:
        """Return the runtime source specification for a source key."""
        return self.source_specs.get(key, default)

    def get_smoothing_specs(self) -> dict[str, Any]:
        """Return thematic smoothing configuration."""
        return self.theme_smoothing_specs

    def get_max_halo(self) -> int:
        """Return the maximum halo required by configured sources."""
        halos = [source_spec.halo_px for source_spec in self.source_specs.values() if
                 getattr(source_spec, "halo_px", None) is not None]
        return max(halos, default=0)

    def get_surface_spec(self, key: str) -> SurfaceSpec | None:
        """Return one normalized surface specification."""
        for surface_spec in self.surfaces:
            if surface_spec.key == key:
                return surface_spec
        return None

    def get_global(self, key: str, default: Any = None) -> Any:
        """Return one top-level configuration value."""
        return self.data.get(key, default)

    def get_hashes(self) -> dict[str, str]:
        """Return deterministic topology, logic, and style hashes."""
        hash_schema = {
            "topology": ["pipeline", "logic", "source_specs"],
            "logic": ["factors", "factor_specs", "noise_profiles", "theme_composite",
                      "theme_factors", "refine_signal", ],
            "style": ["surfaces", "theme_factors", "modifiers", "theme_qml", ],
        }

        hashes: dict[str, str] = {}

        for bucket_name, keys in hash_schema.items():
            bucket_data: dict[str, Any] = {}

            for key in keys:
                if key in self.data:
                    bucket_data[key] = self.data[key]
                    continue

                if key == "theme_qml":
                    theme_qml_path = self.resolve_file("theme_qml",
                                                       used_by="theme",
                                                       require_exists=True, )
                    bucket_data[f"{key}_mtime"] = theme_qml_path.stat().st_mtime

            hashes[bucket_name] = self._generate_hash(bucket_data)

        return hashes

    @staticmethod
    def _generate_hash(data: dict[str, Any]) -> str:
        encoded = json.dumps(data, sort_keys=True).encode("utf-8")
        return hashlib.md5(encoded).hexdigest()

    def resolve_file(
            self, file_key: str, *, used_by: str, require_exists: bool = False, ) -> Path:
        """Resolve a supporting-file key through :class:`FileResolver`."""
        return self._file_resolver.resolve_file(
            file_key, used_by=used_by, require_exists=require_exists,
        )

    def iterate_files(
            self, *, used_by: str, require_exists: bool = False, ):
        """Yield configured supporting files through :class:`FileResolver`."""
        yield from self._file_resolver.iterate_files(
            used_by=used_by, require_exists=require_exists,
        )

    def source_suffix(self, source_key: str, *, used_by: str) -> str:
        """Return a standalone source suffix through :class:`RasterSourceResolver`."""
        return self._raster_source_resolver.source_suffix(source_key, used_by=used_by)

    def resolve_source(
            self, source_key: str, *, build_dir: Path, region: str, used_by: str,
            require_exists: bool = False,
            build_manifest: "InputManifest | None" = None, ) -> Path:
        """Resolve a raster source through :class:`RasterSourceResolver`."""
        return self._raster_source_resolver.resolve_source(
            source_key, build_dir=build_dir, region=region, used_by=used_by,
            require_exists=require_exists, build_manifest=build_manifest,
        )

    def iterate_sources(
            self, *, build_dir: Path, region: str, used_by: str,
            require_exists: bool = False,
            build_manifest: "InputManifest | None" = None, ):
        """Yield configured raster sources through :class:`RasterSourceResolver`."""
        yield from self._raster_source_resolver.iterate_sources(
            build_dir=build_dir, region=region, used_by=used_by,
            require_exists=require_exists, build_manifest=build_manifest,
        )
