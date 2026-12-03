"""Resolve logical supporting-file names in render configurations."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from landweaverserver.common.yml_reader import ConfigValidationError, ConfigValidationMessage


class FileResolver:
    """Resolve supporting-file references relative to a configuration document.

    The ``files`` mapping supplies logical names for resources such as color ramps.
    Relative paths are interpreted from the configuration directory; existence is
    checked only when requested by the caller.

    Args:
        data: Configuration mapping containing the ``files`` section.
        config_path: Path of the configuration document, which establishes the
            base directory for relative paths and appears in diagnostics.
    """

    def __init__(self, data: Mapping[str, Any], config_path: Path) -> None:
        self._data = data
        self._config_path = Path(config_path).expanduser().resolve()

    def resolve_file(
        self, file_key: str, *, used_by: str, require_exists: bool = False
    ) -> Path:
        """Return the canonical path associated with a logical file key.

        Args:
            file_key: Name declared under ``files``.
            used_by: Consumer name for error diagnostics.
            require_exists: Raise a configuration error if the file is absent.

        Returns:
            Resolved absolute filesystem path.

        Raises:
            ConfigValidationError: If the section, key, or required file is missing.
            TypeError: If the configured path is not a string.
            ValueError: If the configured path is empty.
        """
        filename = self._required_file_entry(file_key, used_by=used_by)
        configured_path = Path(filename).expanduser()
        resolved_path = (configured_path.resolve() if configured_path.is_absolute()
                         else (self._config_path.parent / configured_path).resolve())

        if require_exists and not resolved_path.is_file():
            raise ConfigValidationError(
                "Configuration error.",
                config_path=self._config_path,
                validation_messages=[ConfigValidationMessage(
                    section="files",
                    location=file_key,
                    message=f"The file '{file_key}' used by {used_by} could not be found.",
                    suggestion=(f"Correct the path in 'files.{file_key}' or "
                                "place the file at the configured location."),
                    details=f"Resolved path: {resolved_path}\nUsed by: {used_by}",
                )],
            )
        return resolved_path

    def iterate_files(
        self, *, used_by: str, require_exists: bool = False
    ) -> Iterator[tuple[str, Path]]:
        """Yield configured file names with their resolved paths in YAML order.

        Args:
            used_by: Consumer name for error diagnostics.
            require_exists: Require every yielded path to refer to an existing file.

        Yields:
            Pairs of logical file key and resolved path.
        """
        files = self._data.get("files", {})
        if not isinstance(files, dict):
            return
        for file_key in files:
            yield file_key, self.resolve_file(
                file_key, used_by=used_by, require_exists=require_exists
            )

    def _required_file_entry(self, file_key: str, *, used_by: str) -> str:
        """Validate and return the text of a ``files`` entry."""
        section = self._data.get("files")
        if not isinstance(section, dict):
            raise ConfigValidationError(
                "Configuration error.", config_path=self._config_path,
                validation_messages=[ConfigValidationMessage(
                    section="files", location="files",
                    message="The configuration does not define a valid 'files' section.",
                    suggestion=("Add a 'files' section containing the "
                                f"file reference required by {used_by}."),
                    details=f"Used by: {used_by}\nRequested key: {file_key!r}",
                )],
            )
        if file_key not in section:
            raise ConfigValidationError(
                "Configuration error.", config_path=self._config_path,
                validation_messages=[ConfigValidationMessage(
                    section="files", location=file_key,
                    message=(f"The file reference '{file_key}' used by {used_by} "
                             "is not defined in the 'files' section."),
                    suggestion=(f"Add '{file_key}' to the 'files' section "
                                f"or change the reference in {used_by}."),
                    details=(f"Missing configured key: {file_key!r}\n"
                             f"Used by: {used_by}"),
                )],
            )
        value = section[file_key]
        if not isinstance(value, str):
            raise TypeError(
                f"Configuration file reference '{file_key}' used by {used_by} must be text."
            )
        if not value.strip():
            raise ValueError(
                f"Configuration file reference '{file_key}' used by {used_by} cannot be empty."
            )
        return value
