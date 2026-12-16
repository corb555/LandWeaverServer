"""Resolve raster sources declared by standalone or LiteBuild configurations."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any, TYPE_CHECKING

from landweaverserver.common.yml_reader import ConfigValidationError, ConfigValidationMessage

if TYPE_CHECKING:
    from landweaverserver.render.input_manifest import InputManifest


class SourceResolver:
    """Resolve named raster inputs from one of two exclusive source modes.

    The ``sources`` section declares suffixes for standalone raster files.
    An input path is constructed from the build directory, region name, and
    configured suffix. The alternative ``manifest`` section names LiteBuild
    semantic dependency names. In manifest mode, raster paths are obtained from a
    validated build manifest; standalone suffixes are never used as fallback.

    Exactly one of ``sources`` and ``manifest`` must be configured. Resource
    existence is checked on request, not during ordinary configuration editing.

    Configuration:
        step:
            Consuming LiteBuild workflow step whose REQUIRES mapping supplies
            the semantic raster dependencies. Set manifest.step to the exact
            step name, for example Render-LandWeaver. The current default is
            LandWeaver. The loaded manifest must match both this step and the
            requested render region/profile.

        sources:
            In manifest mode, manifest.sources is the list of logical raster
            names available to the renderer. Each name must correspond to a
            dependency in the selected step's REQUIRES mapping. Use these
            names in factor and surface references, not raster filenames.
            Standalone mode instead declares a top-level sources mapping of
            logical names to filename suffixes; the modes are mutually exclusive.

    Args:
        data: Validated render configuration mapping.
        config_path: Configuration file path used in validation diagnostics.
    """

    def __init__(self, data: Mapping[str, Any], config_path: Path) -> None:
        self.data = data
        self.config_path = Path(config_path).expanduser().resolve()

    def _validate_source_mode(self) -> None:
        """Require exactly one declarative raster-source configuration.

        This is a cross-field constraint, so Cerberus' individual field rules
        cannot express it without duplicating the source schemas.
        """
        has_manifest = "manifest" in self.data
        has_sources = "sources" in self.data
        if has_manifest == has_sources:
            message = ("Both 'manifest' and 'sources' are defined. Remove one; "
                       "the chosen section determines raster-source mode."
                       if has_manifest else
                       "Neither 'manifest' nor 'sources' is defined. Define exactly one.")
            raise ConfigValidationError(
                "Invalid raster source configuration.",
                config_path=self.config_path,
                validation_messages=[ConfigValidationMessage(
                    section="manifest" if has_manifest else "sources",
                    location="manifest / sources", message=message,
                    suggestion="Declare 'manifest:' for LiteBuild semantic source names, "
                               "or 'sources:' for standalone raster suffixes.",
                )],
            )


    @property
    def uses_manifest(self) -> bool:
        """Whether this render configuration declares manifest-based sources."""
        return "manifest" in self.data


    @property
    def manifest_step(self) -> str:
        """LiteBuild consuming step; defaults to LandWeaver."""
        if not self.uses_manifest:
            raise ValueError("No 'manifest' section is configured.")
        return self.data["manifest"].get("step", "LandWeaver")


    @property
    def manifest_sources(self) -> list[str]:
        """Semantic raster names declared in the render configuration."""
        if not self.uses_manifest:
            raise ValueError("No 'manifest' section is configured.")
        return self.data["manifest"]["sources"]


    def source_suffix(self, source_key: str, *, used_by: str) -> str:
        """Look up the filename suffix for a standalone raster source.

        Args:
            source_key: Logical name defined under ``sources``.
            used_by: Name of the requesting consumer for diagnostics.

        Returns:
            Suffix appended after the region name when forming the filename.

        Raises:
            ValueError: If manifest mode is active or the value is blank.
            ConfigValidationError: If the section or source key is missing.
            TypeError: If the suffix is not a string.
        """
        if self.uses_manifest:
            raise ValueError(
                "Raster suffix lookup is not available in manifest mode; "
                "resolve the source through the LiteBuild manifest."
            )
        return self._required_text_entry(section_name="sources", entry_key=source_key,
                                         used_by=used_by, entry_kind="raster source")


    def resolve_source(
            self, source_key: str, *, build_dir: Path, region: str, used_by: str,
            require_exists: bool = False,
            build_manifest: "InputManifest | None" = None, ) -> Path:
        """Resolve one raster source using the configuration-declared mechanism.

        A manifest-enabled configuration requires an already validated LiteBuild
        manifest, supplied during job preparation. Standalone configurations retain
        the original region + suffix filename convention. No fallback is permitted.
        This method only resolves paths; it never opens raster datasets.

        Args:
            source_key: Logical raster source identifier.
            build_dir: Directory for standalone raster files.
            region: Region/profile name for the requested raster.
            used_by: Name of the requesting consumer for diagnostics.
            require_exists: Whether the resolved file must already exist.
            build_manifest: Validated LiteBuild manifest in manifest mode;
                must be omitted in standalone mode.

        Returns:
            Resolved raster path.

        Raises:
            ValueError: If the manifest is missing, incompatible, or supplied
                in standalone mode.
            ConfigValidationError: If a required source cannot be resolved.
            TypeError: If a standalone source suffix is not text.
        """
        if self.uses_manifest:
            if build_manifest is None:
                raise ValueError(
                    "The render configuration declares 'manifest:' but no LiteBuild "
                    "manifest was supplied for source resolution."
                )
            if build_manifest.step != self.manifest_step:
                raise ValueError(
                    f"LiteBuild manifest step {build_manifest.step!r} does not "
                    f"match render configuration manifest.step {self.manifest_step!r}."
                )
            if build_manifest.profile != region:
                raise ValueError(
                    f"LiteBuild manifest profile {build_manifest.profile!r} does not "
                    f"match render region {region!r}."
                )
            if source_key not in self.manifest_sources:
                raise ConfigValidationError(
                    "Configuration error.", config_path=self.config_path,
                    validation_messages=[ConfigValidationMessage(
                        section="manifest", location="manifest.sources",
                        message=f"Raster source '{source_key}' used by {used_by} is not declared.",
                        suggestion=f"Add '{source_key}' to 'manifest.sources'.",
                    )],
                )
            resolved_path = build_manifest.source_path(source_key)
            section_name = "manifest"
            location = f"manifest.sources.{source_key}"
            suggestion = (
                f"Check the path for dependency '{source_key}' in "
                f"'{build_manifest.step}.REQUIRES'."
            )
        else:
            if build_manifest is not None:
                raise ValueError(
                    "A LiteBuild manifest was supplied, but the render configuration "
                    "declares standalone 'sources:' mode."
                )
            source_suffix = self.source_suffix(source_key, used_by=used_by)
            resolved_path = (build_dir / f"{region}{source_suffix}").resolve()
            section_name = "sources"
            location = source_key
            suggestion = (
                f"Correct the suffix in 'sources.{source_key}' or place the raster "
                "at the expected location."
            )

        if require_exists and not resolved_path.is_file():
            raise ConfigValidationError(
                "Configuration error.", config_path=self.config_path,
                validation_messages=[ConfigValidationMessage(
                    section=section_name, location=location,
                    message=f"The raster source '{source_key}' used by {used_by} could not be found.",
                    suggestion=suggestion,
                    details=f"Resolved path: {resolved_path}\nUsed by: {used_by}",
                )],
            )
        return resolved_path


    def iterate_sources(
            self, *, build_dir: Path, region: str, used_by: str,
            require_exists: bool = False,
            build_manifest: "InputManifest | None" = None, ) -> Iterator[tuple[str, Path]]:
        """Yield configured logical raster names and their resolved paths.

        Args:
            build_dir: Directory for standalone raster files.
            region: Region/profile name for the requested rasters.
            used_by: Name of the requesting consumer for diagnostics.
            require_exists: Whether each path must refer to an existing file.
            build_manifest: Required manifest for manifest-based resolution.

        Yields:
            Pairs of logical source key and raster path, in configured order.
        """
        sources = self.manifest_sources if self.uses_manifest else self.data.get("sources", {})
        for source_key in sources:
            yield source_key, self.resolve_source(
                source_key, build_dir=build_dir, region=region, used_by=used_by,
                require_exists=require_exists, build_manifest=build_manifest,
            )


    def _required_text_entry(
            self, *, section_name: str, entry_key: str, used_by: str, entry_kind: str, ) -> str:
        """Return one required text entry from a configuration mapping."""
        section = self.data.get(section_name)

        if not isinstance(section, dict):
            raise ConfigValidationError("Configuration error.", config_path=self.config_path,
                                        validation_messages=[
                                            ConfigValidationMessage(section=section_name,
                                                                    location=section_name, message=(
                                                    f"The configuration does not define a valid "
                                                    f"'{section_name}' section."), suggestion=(
                                                    f"Add a '{section_name}' section containing "
                                                    f"the "
                                                    f"{entry_kind} required by {used_by}."),
                                                                    details=(f"Used by: {used_by}\n"
                                                                             f"Requested key: "
                                                                             f"{entry_key!r}"),
                                                                    )], )

        if entry_key not in section:
            raise ConfigValidationError("Configuration error.", config_path=self.config_path,
                                        validation_messages=[
                                            ConfigValidationMessage(section=section_name,
                                                                    location=entry_key, message=(
                                                    f"The {entry_kind} '{entry_key}' used by "
                                                    f"{used_by} "
                                                    f"is not defined in the '{section_name}' "
                                                    f"section."),
                                                                    suggestion=(
                                                                        f"Add '{entry_key}' to "
                                                                        f"the '{section_name}' "
                                                                        f"section "
                                                                        f"or change the reference "
                                                                        f"in {used_by}."),
                                                                    details=(
                                                                        f"Missing configured key: "
                                                                        f"{entry_key!r}\n"
                                                                        f"Used by: {used_by}"),
                                                                    )], )

        value = section[entry_key]

        if not isinstance(value, str):
            raise TypeError(f"Configuration {entry_kind} '{entry_key}' used by "
                            f"{used_by} must be text.")

        if not value.strip():
            raise ValueError(f"Configuration {entry_kind} '{entry_key}' used by "
                             f"{used_by} cannot be empty.")

        return value


