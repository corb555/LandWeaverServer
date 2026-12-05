# keys.py

from dataclasses import dataclass, field, replace
from enum import StrEnum
from pathlib import Path
from typing import Any, Optional, Tuple, Set, FrozenSet, List, Dict, Protocol

import numpy as np

DEFAULT_BUFFER = "canvas"

SourceKey = str
SurfaceKey = str
FactorKey = str

DTYPE_ALIASES = {
    "uint8": np.uint8, "ubyte": np.uint8, "byte": np.uint8, "int16": np.int16, "uint16": np.uint16,
    "int32": np.int32, "uint32": np.uint32, "float32": np.float32, "float": np.float32,
    "float64": np.float64, "double": np.float64,
}


class FileKey(StrEnum):
    """Non-source file keys stored under `cfg['files']`."""

    OUTPUT = "output"
    RAMPS_YML = "ramps_yml"
    THEME_QML = "theme_qml"


@dataclass(frozen=True, slots=True)
class SourceRndrSpec:
    """Configure raster sampling for rendering.

    Configuration:
        halo_px:
            Extra pixels read around each tile to support neighborhood operations.

        dtype:
            Data type used for the raster samples; defaults to float32.
    """

    halo_px: int
    dtype: Any = "float32"


@dataclass(frozen=True, slots=True)
class SourceHWSpec:
    halo_px: int
    dtype: Any


@dataclass(frozen=True, slots=True)
class PipelineRequirements:
    factor_names: Set[str]
    surface_inputs: Set[Any]  # SurfaceKey


@dataclass(frozen=True, slots=True)
class SurfaceSpec:
    """Define a named color surface used by the compositing pipeline.

    Configuration:
        op:
            Registered surface operation, such as ramp or theme.

        desc:
            Human-readable explanation of the surface purpose.

        files:
            Logical supporting-file keys declared under files.

        source:
            Logical input raster identifier where required by the operation.

        required_factors:
            Additional factor dependencies required by the surface.

        input_factor:
            Named factor supplying values to a surface operation.

        color_ramp:
            Logical file key for the color ramp used by a ramp surface.

        modifiers:
            Configured modifier references applied to the surface.

        hidden:
            Exclude this definition from the runtime surface collection.
    """

    key: Any
    op: str
    desc: str
    files: FrozenSet[Any] = None
    source: Optional[Any] = None
    required_factors: Tuple[str, ...] = field(default_factory=tuple)
    input_factor: Optional[str] = None
    color_ramp: Optional[str] = None
    modifiers: Optional[List] = None


class ConfigView(Protocol):
    def factor_on(self, name: str, default: bool = False) -> bool: ...


@dataclass(frozen=True, slots=True)
class FactorSpec:
    """Define a named raster signal used to control rendering effects.

    Configuration:
        op:
            Registered factor operation that computes the signal.

        sources:
            Ordered logical raster source identifiers; required inputs depend on the operation.

        files:
            Logical supporting-file keys required by the factor.

        required_factors:
            Other factor identifiers required before this factor can be evaluated.

        noise_id:
            Named noise profile used by operations that read a top-level noise reference.

        desc:
            Human-readable explanation of the factor purpose.

        categories:
            Category configuration consumed by applicable factor operations.

        params:
            Operation-specific settings; consult the selected operation for their meanings.

        hidden:
            Exclude this definition from the runtime factor collection.
    """

    name: str
    op: str
    sources: Tuple[str, ...] = field(default_factory=tuple)
    files: Tuple[str, ...] = field(default_factory=tuple)
    required_factors: Tuple[str, ...] = field(default_factory=tuple)
    noise_id: Optional[str] = None
    desc: str = ""
    categories: Dict[str, Any] = field(default_factory=dict)
    # some other parameters
    params: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class BlendSpec:
    """Configure one ordered step of the rendering compositing pipeline.

    Configuration:
        name:
            Unique step identity used for navigation and diagnostics.

        op:
            Registered compositing operation to execute.

        enabled:
            Whether the step executes; false skips it without removing the definition.

        desc:
            Human-readable explanation of the step purpose.

        factor:
            Named spatial factor controlling the operation; interpretation depends on the operation.

        input_surfaces:
            Ordered names of source surfaces read by the operation.

        output_surface:
            Name of the new surface produced by an operation that writes a surface.

        buffer:
            Named working image read or written by the operation; defaults to canvas.

        merge_buffer:
            Name of the second working buffer for a buffer merge.

        scale:
            Multiplier applied to the selected factor before bias and contrast; 1 is neutral.

        bias:
            Offset added after scaling; nonzero bias clips the result to 0..1.

        contrast:
            Contrast adjustment around 0.5 after scaling and bias. Zero is neutral; nonzero values use gain 1 + 10 * contrast and clip to 0..1.

        params:
            Operation-specific configuration settings.

        system_params:
            Separate operation-specific system settings, such as specular highlight color and intensity.

        mask_nm:
            Named factor used by operations that support a region mask.

        hidden:
            Exclude the step from the runtime pipeline.
    """

    op: str
    desc: str = ""
    enabled: bool = True
    factor: Optional[str] = None
    mask_nm: Optional[str] = None
    input_surfaces: List[SurfaceKey] = field(default_factory=list)
    output_surface: Optional[SurfaceKey] = None
    buffer: str = DEFAULT_BUFFER  # default buffer
    merge_buffer: Optional[str] = None
    scale: float = 1.0
    contrast: float = 0.0
    bias: float = 0.0
    # some other Parameters
    params: Dict[str, Any] = field(default_factory=dict)
    system_params: Dict[str, Any] = field(default_factory=dict)
    name: str = ""
    source_index: int = -1


@dataclass(frozen=True, slots=True)
class NoiseSpec:
    """Describe the spatial scales and pattern of a named noise profile.

    Configuration:
        sigmas:
            Spatial scales in pixels; small values produce fine texture and large values broad patches.

        weights:
            Relative layer strengths, in the same order as sigmas. Nonpositive weights disable a layer.

        stretch:
            Vertical and horizontal scale multipliers; [1, 1] is isotropic.

        seed_offset:
            Offset from the global seed, changing the pattern without changing its scale.

        desc:
            Human-readable explanation of the noise profile purpose.

        hidden:
            Exclude the definition from the runtime noise specification collection.
    """

    id: str
    sigmas: Tuple[float, ...]
    weights: Tuple[float, ...]
    stretch: Tuple[float, float] = (1.0, 1.0)
    seed_offset: int = 0
    desc: str = ""


@dataclass(frozen=True, slots=True)
class SurfaceModifierSpec:
    """Configure noise-driven color variation applied to a surface.

    Configuration:
        op:
            Registered surface modifier operation, such as color_mottle.

        desc:
            Human-readable explanation of the modifier purpose.

        shift_noise_id:
            Named noise profile controlling the spatial pattern of RGB shifts.

        max_rgb_shift:
            Maximum strength of the noise-driven RGB shift.

        rgb_shift_vector:
            Three relative red, green and blue shift directions; positive values increase a channel and negative values decrease it.

        hidden:
            Exclude the modifier from the runtime modifier collection.
    """

    max_rgb_shift: float
    rgb_shift_vector: Tuple[float, float, float]
    shift_noise_id: str
    desc: str = ""
    op: str = ""


@dataclass(frozen=False, slots=True)
class RequiredResources:
    """The master manifest produced by scanning the pipeline."""
    #  Sources
    sources: Dict[SourceKey, Path]
    files: Set[FileKey]
    factor_inputs: Set[str]

    # The Geometry Master
    anchor_key: SourceKey

    # Procedural Resources
    noise_profiles: Dict[str, NoiseSpec]

    # Surface Management
    surface_inputs: Set[SurfaceKey]
    primary_surface: Optional[SurfaceKey]

    # --- THE HASHES ---
    # Initialized as empty strings, populated by TaskResolver
    geography_hash: str = ""
    logic_hash: str = ""
    style_hash: str = ""
    topology_hash: str = ""

    def with_hashes(
            self, geography_hash: str, hashes: dict
    ) -> 'RequiredResources':
        """
        Returns a copy of the resources with updated content hashes.
        Uses dataclasses.replace to handle the object update cleanly.
        """
        return replace(self, geography_hash=geography_hash, logic_hash=hashes["logic"],
                       style_hash=hashes["style"], topology_hash=hashes["topology"])


@dataclass(frozen=True, slots=True)
class ResolvedManifest:
    resources: RequiredResources
    file_map: Dict[str, str]  # Key -> Path string
    factor_details: List[FactorSpec]
    surface_details: List[SurfaceSpec]
    pipeline: List[BlendSpec]
