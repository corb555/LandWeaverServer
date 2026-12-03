"""Generic, validated YAML configuration document for server-side reading."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Optional, Type, Self

from cerberus import Validator
from landweaverserver.common.yml_reader import ConfigLoader

class ConfigDocument:
    """Validated YAML configuration for server-side use.

    The document is schema-agnostic. A Cerberus schema is supplied when the
    configuration is loaded, allowing the same class to be used for render,
    pipeline, and other LandWeaver configuration files.

    Args:
        config_path: Current or intended configuration file path.
        data: Validated and normalized configuration data.
        schema: Cerberus schema used for this document.
        validator_class: Optional custom Cerberus validator class.
    """

    def __init__(
            self, config_path: Path, data: dict[str, Any], *, schema: dict[str, Any],
            validator_class: Optional[Type[Validator]] = None, ) -> None:
        self._data = data
        self._config_path = config_path.expanduser().resolve()
        self._schema = schema
        self._validator_class = validator_class

    @classmethod
    def _from_loaded_data(
            cls, config_path: Path, data: dict[str, Any], *, schema,
            validator_class=None, ) -> Self:
        return cls(config_path=config_path, data=data, schema=schema,
                   validator_class=validator_class, )

    @classmethod
    def load(
            cls, file_path: Path | str, *, schema: dict[str, Any],
            validator_class: Optional[Type[Validator]] = None, ) -> Self:
        """Load, validate, and normalize a YAML configuration.

        Configuration exceptions raised by ``ConfigLoader`` are allowed to
        propagate so callers can decide how to present or recover from them.

        Args:
            file_path: Configuration file to load.
            schema: Cerberus schema used to validate the document.
            validator_class: Optional custom Cerberus validator class.

        Returns:
            Validated configuration document.
        """
        config_path = Path(file_path).expanduser().resolve()

        if validator_class is None:
            loader = ConfigLoader(schema=schema)
        else:
            loader = ConfigLoader(schema=schema, validator_class=validator_class, )

        parsed = loader.read(config_path, normalize=True, )

        return cls._from_loaded_data(config_path, parsed, schema=schema,
                                     validator_class=validator_class, )

    def get_section(
            self, section_name: str, default: Any = None, ) -> Any:
        """Return a top-level configuration section."""
        return self._data.get(section_name, default)

    def validate(self, *, normalize: bool = False) -> dict[str, Any]:
        """Validate the current in-memory configuration.

        Args:
            normalize: Apply schema normalization and return the normalized
                document when true.

        Returns:
            Validated document.

        Raises:
            ConfigError: If validation fails.
        """

        if self._validator_class is None:
            loader = ConfigLoader(schema=self._schema)
        else:
            loader = ConfigLoader(schema=self._schema, validator_class=self._validator_class, )

        validated = loader.validate(self._data, config_path=self._config_path,
                                    normalize=normalize, )

        return validated if isinstance(validated, dict) else self._data

    @property
    def data(self) -> dict[str, Any]:
        """Return the in-memory configuration dictionary.

        Callers must not modify job configuration files.
        """
        return self._data

    @property
    def config_path(self) -> Path:
        """Return the current or intended configuration path."""
        return self._config_path

    @property
    def config_dir(self) -> Path:
        """Return the directory containing the configuration file."""
        return self._config_path.parent

    @property
    def schema(self) -> dict[str, Any]:
        """Return the schema associated with this configuration."""
        return self._schema

    @classmethod
    def section_metadata(cls, section_name: str) -> dict[str, Any]:
        """Return editor metadata for a top-level configuration section.

        The generic default is whole-section editing. Domain-specific
        configuration classes override this for sections whose direct
        children should be exposed as navigable items.
        """
        del cls, section_name

        return {
            "mode": "section", "item_label": "",
        }

    @classmethod
    def section_item_names(
            cls, section_name: str, section_data: dict[str, Any] | list[Any], ) -> list[str]:
        """Return direct child names for an item-oriented section.

        Mapping sections use their direct child keys as item names.

        List sections may define ``item_name_field`` in section metadata.
        Each direct list item must then be a mapping containing a non-empty
        text value for that field.

        ``section_data`` should come from the caller's current parsed YAML so
        unsaved editor changes are reflected immediately. Existing YAML order
        is preserved.
        """
        metadata = cls.section_metadata(section_name)
        item_name_field = metadata.get("item_name_field")

        if isinstance(section_data, dict):
            return [str(name) for name in section_data.keys()]

        if isinstance(section_data, list):
            if not item_name_field:
                raise TypeError(f"Configuration section '{section_name}' is a list but "
                                "does not define an 'item_name_field'.")

            item_names: list[str] = []

            for index, item in enumerate(section_data):
                if not isinstance(item, dict):
                    raise ValueError(f"Item {index} in configuration section "
                                     f"'{section_name}' must be a dictionary.")

                if item_name_field not in item:
                    raise ValueError(f"Item {index} in configuration section "
                                     f"'{section_name}' does not define "
                                     f"'{item_name_field}'.")

                item_name = item[item_name_field]

                if not isinstance(item_name, str) or not item_name.strip():
                    raise ValueError(f"Item {index} in configuration section "
                                     f"'{section_name}' must define a non-empty text "
                                     f"value for '{item_name_field}'.")

                item_names.append(item_name)

            return item_names

        raise TypeError(f"Configuration section '{section_name}' must be a dictionary "
                        "or list to expose named items.")

