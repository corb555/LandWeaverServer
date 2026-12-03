"""Read LiteBuild profile manifests for LandWeaver raster input resolution.

WARNING - The Manifest Subsystem is the most complex part of LandWeaverServer
and the number one source of defects. Always review MANIFEST_DEFECTS.md to ensure
you are not reintroducing another defect.

This module validates LiteBuild manifest input declarations and provides a
resolved source paths. Raster files are never opened.
Paths within manifests resolve against their declared project root.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import yaml


class InputManifest:
    """Validated INPUTS and direct REQUIRES for one consuming LiteBuild step.

    Call :meth:`load` once during job preparation, then use
    :meth:`source_path` and :meth:`verify_config_inputs`. REQUIRES keys
    are semantic raster source names. INPUTS is the flat inventory of all
    resolved input file paths, including upstream outputs.
    """

    def __init__(
        self, *, path: Path, project_root: Path, profile: str,
        step: str, inputs: frozenset[Path], requires: dict[str, Path],
    ) -> None:
        self.path = path
        self.project_root = project_root
        self.profile = profile
        self.step = step
        self.inputs = inputs
        self.requires = requires

    @classmethod
    def load(
        cls, path: str | Path, *, expected_profile: str, step: str = "LandWeaver",
    ) -> "InputManifest":
        """Load a profile manifest and validate the selected consuming step.

        Raises ValueError for malformed declarations and OSError for files that
        cannot be opened. These are job-preparation errors, not daemon failures.
        """
        manifest_path = Path(path).expanduser().resolve(strict=False)
        if not isinstance(expected_profile, str) or not expected_profile.strip():
            raise ValueError("Expected LiteBuild profile must be nonempty text.")
        if not isinstance(step, str) or not step.strip():
            raise ValueError("LiteBuild consuming step must be nonempty text.")
        try:
            with manifest_path.open("r", encoding="utf-8") as stream:
                payload = yaml.safe_load(stream)
        except yaml.YAMLError as exc:
            raise ValueError(f"Invalid LiteBuild manifest YAML '{manifest_path}': {exc}") from exc
        except (OSError, UnicodeError) as exc:
            raise OSError(f"Cannot read LiteBuild manifest '{manifest_path}': {exc}") from exc

        def invalid(message: str) -> ValueError:
            return ValueError(f"LiteBuild manifest '{manifest_path}': {message}")

        if not isinstance(payload, dict):
            raise invalid("top-level YAML must be a mapping.")
        metadata = payload.get("MANIFEST")
        if not isinstance(metadata, dict):
            raise invalid("missing or invalid 'MANIFEST' metadata mapping.")
        version = metadata.get("version")
        if type(version) is not int or version != 1:
            raise invalid(f"unsupported MANIFEST.version {version!r}; expected integer 1.")
        root_text = metadata.get("project_root")
        if not isinstance(root_text, str) or not root_text.strip():
            raise invalid("MANIFEST.project_root must be a nonempty absolute path.")
        root = Path(root_text).expanduser()
        if not root.is_absolute() or "{" in root_text or "}" in root_text:
            raise invalid(f"MANIFEST.project_root must be an absolute resolved path: {root_text!r}.")
        root = root.resolve(strict=False)
        profile = metadata.get("profile")
        if not isinstance(profile, str) or not profile.strip():
            raise invalid("MANIFEST.profile must be nonempty text.")
        if profile != expected_profile:
            raise invalid(f"profile mismatch: expected {expected_profile!r}, found {profile!r}.")

        section = payload.get(step)
        if not isinstance(section, dict):
            raise invalid(f"consuming step '{step}' is missing or not a mapping.")
        raw_inputs = section.get("INPUTS")
        raw_requires = section.get("REQUIRES")
        if not isinstance(raw_inputs, list):
            raise invalid(f"step '{step}'.INPUTS must be a list of file paths.")
        if not isinstance(raw_requires, dict):
            raise invalid(f"step '{step}'.REQUIRES must be a semantic name-to-path mapping.")

        def resolve(value: Any, *, location: str) -> Path:
            if not isinstance(value, str) or not value.strip():
                raise invalid(f"{location} must be a nonempty file path; got {value!r}.")
            if "{" in value or "}" in value:
                raise invalid(f"{location} contains an unresolved placeholder: {value!r}.")
            candidate = Path(value).expanduser()
            return (candidate if candidate.is_absolute() else root / candidate).resolve(strict=False)

        def resolve_mapping(entries: dict, *, field: str) -> dict[str, Path]:
            paths = {}
            for name, value in entries.items():
                if not isinstance(name, str) or not name.strip():
                    raise invalid(f"step '{step}'.{field} has an invalid name: {name!r}.")
                paths[name] = resolve(value, location=f"{step}.{field}.{name}")
            return paths

        inputs = frozenset(
            resolve(value, location=f"{step}.INPUTS[{index}]")
            for index, value in enumerate(raw_inputs)
        )
        requires = resolve_mapping(raw_requires, field="REQUIRES")
        return cls(path=manifest_path, project_root=root, profile=profile,
                   step=step, inputs=inputs, requires=requires)

    def source_path(self, source_key: str) -> Path:
        """Return the direct REQUIRES path for a semantic raster source.

        Args:
            source_key: Semantic dependency name in the consuming step.

        Returns:
            Resolved raster path, without opening the raster.

        Raises:
            ValueError: If the semantic dependency is not declared.
        """
        if source_key not in self.requires:
            raise ValueError(
                f"LiteBuild manifest '{self.path}': raster source '{source_key}' "
                f"is missing from step '{self.step}'.REQUIRES. "
                "Declare the semantic dependency in the LiteBuild workflow."
            )
        return self.requires[source_key]

    def verify_config_inputs(
        self, *, config_path: str | Path, files: Mapping[str, str | Path],
    ) -> None:
        """Verify the config and all resolved `files:` assets are declared INPUTS.

        `files` must be a mapping of logical file key to canonical resolved path,
        as supplied by RenderConfig.iterate_files(). This checks *declarations*,
        not existence; the existing render checks own missing-file diagnostics.
        The manifest is intentionally not required to list itself in INPUTS.
        """
        config = Path(config_path).expanduser().resolve(strict=False)
        if config not in self.inputs:
            raise ValueError(
                f"LiteBuild manifest '{self.path}': render configuration '{config}' "
                f"is missing from consuming step '{self.step}'.INPUTS."
            )
        for key, value in files.items():
            asset = Path(value).expanduser().resolve(strict=False)
            if asset not in self.inputs:
                raise ValueError(
                    f"LiteBuild manifest '{self.path}': configured files.{key} "
                    f"('{asset}') is missing from consuming step '{self.step}'.INPUTS. "
                    "Declare it as an input to the LiteBuild rendering step."
                )
