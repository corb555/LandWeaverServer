from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import (Any, Dict)

from landweaverserver.common.keys import SourceKey, SourceRndrSpec, SourceHWSpec, DTYPE_ALIASES
import numpy as np


# system_config.py

@dataclass(slots=True)
class SystemConfig:
    defs: Dict[str, Any]
    source_specs: Dict[SourceKey, SourceRndrSpec]

    @classmethod
    def load_engine_specs(
            cls, engine_config_path: Path, ) -> "SystemConfig":
        """
        ROUTINE 0: Cold Boot Loader.
        Parses settings yml to define the capacity of the machine.
        This is used to initialize EngineResources and SHM pools.
        """
        import yaml

        context = "[SystemConfig] Load engine specs"

        with open(engine_config_path, "r") as f:
            defs = yaml.safe_load(f)

        system = defs.get("system")
        source_specs = defs.get("source_specs")

        try:
            system_max_halo = int(system.get("max_halo"))

            hw_source_specs = {}

            if source_specs:
                for dname, dtype_name in source_specs.items():
                    dkey = to_enum_sys(SourceKey, dname)

                    dtype = _parse_dtype(dtype_name, where=f"source_specs.{dname}", )

                    hw_source_specs[dkey] = SourceHWSpec(dtype=dtype, halo_px=system_max_halo, )

            return cls(defs=defs, source_specs=hw_source_specs, )

        except MemoryError as e:
            print(f"❌ FATAL ENGINE START ERROR: {context} -> {str(e)}")
            raise SystemExit(1)

    def get(self, path: str, default: Any = None) -> Any:
        """
        Access nested engine settings using dot notation.
        Example: cfg.get_setting("system.socket_path")
        """
        parts = path.split(".")
        val = self.defs
        for part in parts:
            if isinstance(val, dict):
                val = val.get(part)
            else:
                return default
        return val if val is not None else default


def _parse_dtype(v: Any, *, where: str) -> np.dtype:
    """Parse dtype from config values."""
    if v is None:
        raise ValueError(f"{where}: dtype is None")

    if isinstance(v, np.dtype):
        return v

    if isinstance(v, type) and issubclass(v, np.generic):
        return np.dtype(v)

    if isinstance(v, str):
        key = v.strip()
        if key in DTYPE_ALIASES:
            return np.dtype(DTYPE_ALIASES[key])
        raise ValueError(f"{where}: unknown dtype string '{v}'")

    raise ValueError(f"{where}: unsupported dtype {type(v).__name__}: {v!r}")


def to_enum_sys(key_cls, value):
    """Converts YAML strings to their corresponding Enum values with helpful hints."""
    if value is None:
        return None
    try:
        # Enums lookup by value
        return key_cls(value)
    except ValueError:
        # Extract all valid values from the Enum class
        valid_options = [item.value for item in key_cls]

        # Format the error message with the "Available" hint
        raise ValueError(f"❌ CONFIG ERROR: '{value}' is not a valid {key_cls.__name__}.\n"
                         f"👉 Available: {', '.join(map(str, valid_options))}") from None  #  #
        # 'from None' hides the original internal traceback for a cleaner CLI
