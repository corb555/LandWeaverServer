"""Generate and sample configurable seamless noise for raster rendering.

Natural landscapes contain variation at many spatial scales: broad regional
changes are overlaid with progressively smaller terrain, vegetation, and
surface patterns. Single-scale noise generally looks either excessively smooth
or unnaturally granular. This engine produces Fractional Brownian Motion (fBm) style noise by combining
independent random fields that have been Gaussian-filtered at different scales.
The result can provide broad variation and fine texture within one reproducible
field.

This noise generator produces:

- Natural-looking rather than  synthetic texture
- Variation at several spatial scales
- Deterministic output
- Seamless periodic boundaries
- Optional directional structure
- Efficient reuse across render workers

Each layer, often called an octave, represents a different size of variation:

Large-scale layers create broad regions, swells, or ridges.
Medium-scale layers create terrain-like structure.
Small-scale layers add grain and surface texture.

Each layer is tuneable providing a wide range of effects

Gaussian filtering is performed in the frequency domain with two-dimensional
Fast Fourier Transforms (FFTs). This  provides several benefits:

* Broad filters remain practical because FFT cost is determined primarily by
  array dimensions rather than Gaussian radius.
* FFT filtering uses periodic boundary conditions. The generated field can
  therefore repeat without a hard discontinuity, while the padded cache exposes
  wrapped pixels to render windows that cross the core boundary.
* Gaussian filtering has no preferred direction when ``stretch=(1, 1)``,
  reducing grid-aligned artifacts. Unequal stretch values intentionally create
  elongated or directional patterns.

Noise profiles configure the Gaussian scales (``sigmas``), the contribution of
each scale (``weights``), directional stretching, and deterministic seed
offsets. These controls allow the same engine to produce fine surface grain,
broad regional modulation, or directional features such as dunes and glacial
flow patterns.

Typical cartographic uses include adding variation to flat land-cover colors,
modulating masks to create more organic visual transitions, introducing subtle
micro-relief before visual hillshading, and breaking up repeated surface
patterns.

Generating several 2048-by-2048 multi-scale FFT fields is computationally
expensive. This can  pre-generate configured profiles using multiple worker
threads and store each completed field in a shared-memory
cache that are padded. Multiple renderer processes can use these caches rather than
regenerating the noise or copying the complete arrays into private memory.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from multiprocessing.shared_memory import SharedMemory
from typing import Any, Optional, Tuple, TYPE_CHECKING

if TYPE_CHECKING:
    from rasterio.windows import Window

import numpy as np

DEFAULT_NOISE_SEED = 42

CORE_NOISE_SIZE = 2048
PERIODIC_PADDING_SIZE = 512
MAX_RENDER_TILE_SIZE = 384
NOISE_DTYPE = np.float32
NORMALIZED_NOISE_STD = 0.10
_DENSITY_CDF_BINS = 4096

_ROW_ROLL = 503
_COLUMN_ROLL = 503
_PRIMARY_MIX_WEIGHT = 0.7
_SHIFTED_MIX_WEIGHT = 0.3
_CENTER_OFFSET = 0.5
_NORMALIZATION_EPSILON = 1e-6
_STATISTICS_PERCENTILES = (5, 95)


@dataclass(frozen=True, slots=True)
class NoiseParams:
    """Fully resolved inputs for one deterministic production noise field.

    Args:
        sigmas: Gaussian scales in pixels.
        weights: Contribution of each corresponding scale.
        stretch: Vertical and horizontal scale multipliers.
        seed: Effective seed, including any profile-specific offset.
        shape: Core output dimensions as ``(height, width)``.
        normalize: Standardize the complete field to zero mean and fixed
            standard deviation after production mixing.
    """

    sigmas: tuple[float, ...]
    weights: tuple[float, ...]
    stretch: tuple[float, float] = (1.0, 1.0)
    seed: int = DEFAULT_NOISE_SEED
    shape: tuple[int, int] = (CORE_NOISE_SIZE, CORE_NOISE_SIZE)

    normalize: bool = False

    def __post_init__(self) -> None:
        """Validate generation inputs before allocating FFT arrays."""
        if type(self.normalize) is not bool:
            raise ValueError("Noise normalize must be a boolean.")
        if len(self.shape) != 2 or any(
                not isinstance(size, int) or size <= 0 for size in self.shape
        ):
            raise ValueError("Noise shape must contain two positive integer dimensions.")

        if (not self.sigmas or len(self.sigmas) != len(self.weights)
                or len(self.stretch) != 2
                or not all(np.isfinite(self.sigmas))
                or not all(np.isfinite(self.weights))
                or not all(np.isfinite(self.stretch))
                or any(s <= 0 for s in self.sigmas)
                or any(s <= 0 for s in self.stretch)
                or not any(w > 0 for w in self.weights)):
            raise ValueError("Noise profile has invalid sigmas, weights or stretch.")

    @classmethod
    def from_profile(
            cls, profile: Any, *, base_seed: int = DEFAULT_NOISE_SEED,
            shape: tuple[int, int] = (CORE_NOISE_SIZE, CORE_NOISE_SIZE),
    ) -> "NoiseParams":
        """Resolve a configured profile into immutable generation parameters.

        Args:
            profile: Mapping or typed object describing a noise profile.
            base_seed: Global noise seed before the profile-specific offset.
            shape: Core output dimensions.

        Returns:
            Immutable parameters suitable for generation and value comparison.
        """
        def get(key: str, default: Any = None) -> Any:
            return (profile.get(key, default) if isinstance(profile, Mapping)
                    else getattr(profile, key, default))

        return cls(
            sigmas=tuple(float(value) for value in get("sigmas")),
            weights=tuple(float(value) for value in get("weights")),
            stretch=tuple(float(value) for value in get("stretch", (1.0, 1.0))),
            seed=base_seed + int(get("seed_offset", 0)),
            shape=shape,
            normalize=get("normalize", False),
        )


def generate_noise_profile(params: NoiseParams) -> np.ndarray:
    """Generate the production noise field without shared memory.

    The returned core includes the same roll/mix and center offset used by
    shared-memory rendering, so these parameters also describe its exact
    content for client-side freshness comparisons.

    Args:
        params: Fully resolved, immutable noise-generation parameters.

    Returns:
        Float32 core field after production roll/mix, centered near zero.
        When normalization is enabled, its mean is zero and its standard
        deviation is ``NORMALIZED_NOISE_STD`` to floating-point precision.
    """
    core_tile = generate_fbm_noise_tile(
        shape=params.shape,
        sigmas=params.sigmas,
        weights=params.weights,
        stretch=params.stretch,
        seed=params.seed,
    )
    shifted_tile = np.roll(
        core_tile, shift=(-_ROW_ROLL, -_COLUMN_ROLL), axis=(0, 1),
    )
    mixed_tile = (
        core_tile * _PRIMARY_MIX_WEIGHT
        + shifted_tile * _SHIFTED_MIX_WEIGHT
        - _CENTER_OFFSET
    ).astype(NOISE_DTYPE)
    return normalize_noise(mixed_tile) if params.normalize else mixed_tile


def normalize_noise(noise: np.ndarray) -> np.ndarray:
    """Standardize a complete unpadded noise field without clipping.

    Args:
        noise: Full production core, after roll/mix and centering.

    Returns:
        Float32 field with zero mean and fixed population standard deviation.

    Raises:
        ValueError: If the field is nonfinite or has negligible variance.
    """
    values = np.asarray(noise, dtype=np.float64)
    if values.ndim != 2 or not values.size or not np.isfinite(values).all():
        raise ValueError("Noise normalization requires a finite, nonempty 2D field.")
    mean = values.mean()
    std = values.std()
    if std <= _NORMALIZATION_EPSILON:
        raise ValueError("Cannot normalize a noise field with negligible variance.")
    return ((values - mean) * (NORMALIZED_NOISE_STD / std)).astype(NOISE_DTYPE)


def generate_fbm_noise_tile(
        shape: tuple[int, int], *, sigmas: tuple[float, ...] = (1.5, 4.0, 10.0),
        weights: tuple[float, ...] = (0.4, 0.3, 0.3), stretch: tuple[float, float] = (1.0, 1.0),
        seed: int = 42, ) -> np.ndarray:
    """Generate a seamless, multi-scale two-dimensional noise tile via spectral filtering.

    Why Spectral Filtering Instead of Perlin or Spatial Blurring?
    -------------------------------------------------------------
    1. Perfect Boundary Periodicity:
       Convolving in the 2D frequency domain via the Fast Fourier Transform (FFT)
       inherently operates over a torus. The resulting tile seamlessly tiles
       infinitely in all directions without the boundary seams, edge fading, or
       mirroring required by spatial kernel convolutions or lattice gradient noise.

    2. O(N log N) Large-Scale Structure:
       A spatial Gaussian blur with a standard deviation of ``sigma=50`` or ``100``
       requires massive kernel sizes (hundreds of pixels wide), making multi-scale
       spatial blurring prohibitively slow on 2048x2048 matrices. In frequency
       space, a Gaussian transfer function is an elementwise multiplication that
       costs the exact same regardless of whether ``sigma`` is 0.5 or 500.0.

    3. Continuous Anisotropic Stretching:
       Unlike lattice noise (Perlin/Simplex), which is prone to grid alignment and
       axial artifacts when non-uniformly scaled, frequency-domain scaling reshapes
       the elliptical Gaussian envelope continuously, yielding realistic directional
       strata (e.g., wind erosion, sedimentary banding, or foliage drift).

    Args:
        shape: Output ``(height, width)`` dimensions in pixels.
        sigmas: Standard deviations of the Gaussian filter for each octave,
            expressed in pixel units. Smaller values isolate high-frequency grain;
            larger values produce broad, rolling macro-structures.
        weights: Amplitude contribution for each octave. Nonpositive weights
            silently bypass octave computation.
        stretch: ``(vertical_mult, horizontal_mult)`` applied to all sigmas.
            Values other than ``(1.0, 1.0)`` elongate features directionally.
        seed: Deterministic random seed ensuring identical results across runs.

    Returns:
        A 2D array of type ``float32`` normalized to the range ``[0.0, 1.0]``.
    """
    random_generator = np.random.default_rng(seed)
    height, width = shape
    composite = np.zeros(shape, dtype=NOISE_DTYPE)

    # Gaussian filtering is separable in squared frequency. Compute the axes
    # once because every octave uses the same output dimensions.
    vertical_frequency = np.fft.fftfreq(height)[:, np.newaxis]
    horizontal_frequency = np.fft.fftfreq(width)
    vertical_frequency_squared = vertical_frequency ** 2
    horizontal_frequency_squared = horizontal_frequency ** 2

    for sigma, octave_weight in zip(sigmas, weights):
        if octave_weight <= 0:
            continue

        octave_noise = random_generator.uniform(-0.5, 0.5, shape).astype(NOISE_DTYPE)
        vertical_sigma = sigma * stretch[0]
        horizontal_sigma = sigma * stretch[1]

        noise_frequency = np.fft.fft2(octave_noise)

        # Fourier transform of a Gaussian with the configured standard
        # deviations. FFT-domain multiplication performs periodic convolution.
        gaussian_transfer = np.exp(-2 * np.pi ** 2 * (
                vertical_sigma ** 2 * vertical_frequency_squared + horizontal_sigma ** 2 *
                horizontal_frequency_squared))
        octave_noise = np.fft.ifft2(noise_frequency * gaussian_transfer).real

        octave_minimum = octave_noise.min()
        octave_maximum = octave_noise.max()
        octave_range = octave_maximum - octave_minimum
        if octave_range > _NORMALIZATION_EPSILON:
            octave_noise = (octave_noise - octave_minimum) / octave_range

        composite += float(octave_weight) * octave_noise

    composite_minimum = composite.min()
    composite_maximum = composite.max()
    composite_range = composite_maximum - composite_minimum
    if composite_range > _NORMALIZATION_EPSILON:
        composite = (composite - composite_minimum) / composite_range

    return composite.astype(NOISE_DTYPE)


def noise_statistics(noise: np.ndarray) -> tuple[float, ...]:
    """Measure the complete production core before periodic padding.

    Args:
        noise: Two-dimensional production noise field.

    Returns:
        Minimum, maximum, mean, standard deviation, P05 and P95.
    """
    p05, p95 = np.percentile(noise, _STATISTICS_PERCENTILES)
    return (float(noise.min()), float(noise.max()),
            float(noise.mean(dtype=np.float64)),
            float(noise.std(dtype=np.float64)), float(p05), float(p95))


def calibrate_density_noise(core: np.ndarray) -> np.ndarray:
    """Transform a production noise core into empirical percentile noise.

    Args:
        core: Finite, nonconstant, unpadded two-dimensional noise field.

    Returns:
        Float32 percentile field with the original spatial structure.

    Raises:
        ValueError: If the field is empty, nonfinite or constant.
    """
    if core.ndim != 2 or not core.size or not np.isfinite(core).all():
        raise ValueError("Density requires finite, nonconstant noise.")
    low, high = float(core.min()), float(core.max())
    if low >= high:
        raise ValueError("Density requires finite, nonconstant noise.")
    counts, edges = np.histogram(core, bins=_DENSITY_CDF_BINS, range=(low, high))
    cdf = np.concatenate(([0.0], np.cumsum(counts) / core.size))
    return np.interp(core, edges, cdf).astype(NOISE_DTYPE)


@dataclass(slots=True)
class NoiseProvider:
    """
    Procedural noise provider
    The 'tile' is stored once for all processes in Shared Memory to avoid large I/O
    """
    shm_name: str
    shape: Tuple[int, int]
    dtype: np.dtype

    # Internal handles
    _shm: Optional[SharedMemory] = field(default=None, init=False, repr=False)
    _tile: Optional[np.ndarray] = field(default=None, init=False, repr=False)

    density_shm_name: Optional[str] = None
    _density_shm: Optional[SharedMemory] = field(default=None, init=False, repr=False)
    _density_tile: Optional[np.ndarray] = field(default=None, init=False, repr=False)

    def __getstate__(self):
        return {
            "shm_name": self.shm_name, "shape": self.shape, "dtype": self.dtype,
            "density_shm_name": self.density_shm_name,
        }

    def __setstate__(self, state):
        """Restore metadata; _shm and _tile remain None until attach() is called."""
        self.shm_name = state["shm_name"]
        self.shape = state["shape"]
        self.dtype = state["dtype"]
        self._shm = None
        self._tile = None
        self.density_shm_name = state["density_shm_name"]
        self._density_shm = None
        self._density_tile = None

    def attach_shm(self) -> None:
        """WORKER SIDE: Map the shared memory into local process space."""
        if self._tile is None:
            self._shm = SharedMemory(name=self.shm_name)
            self._tile = np.ndarray(self.shape, dtype=self.dtype, buffer=self._shm.buf)
        if self.density_shm_name is not None and self._density_tile is None:
            self._density_shm = SharedMemory(name=self.density_shm_name)
            self._density_tile = np.ndarray(self.shape, dtype=self.dtype,
                                          buffer=self._density_shm.buf)

    def get_noise_signal(self, r_base: int, c_base: int, h: int, w: int) -> np.ndarray:
        """
        fast slice for modifiers and LUTs.
        Returns a strictly (H, W, 1) float32 view.
        """
        # 1. Normalize start coordinates against the core pattern size (2048)
        # This ensures we always start within the valid core.
        r0 = r_base % CORE_NOISE_SIZE
        c0 = c_base % CORE_NOISE_SIZE

        # 2. Slice from the PADDED shared memory buffer.
        # Guaranteed contiguous because buffer is 2560px (2048 + 512 pad).
        # Adding [..., np.newaxis] is a 0ms 'view' operation.
        return self.tile[r0: r0 + h, c0: c0 + w, np.newaxis]

    def density_noise(self, window: "Window") -> np.ndarray:
        """Sample noise remapped to an approximately uniform distribution.

        Args:
            window: Spatial window in anchor raster pixel coordinates.

        Returns:
            Float32 shared-memory view calibrated against the unpadded core.

        Raises:
            ValueError: If the percentile cache has not been attached.
        """
        if self._density_tile is None:
            raise ValueError("Density noise was not prepared and attached.")
        h, w = int(window.height), int(window.width)
        r0 = int(window.row_off) % CORE_NOISE_SIZE
        c0 = int(window.col_off) % CORE_NOISE_SIZE
        return self._density_tile[r0:r0 + h, c0:c0 + w]

    def close(self) -> None:
        """Close local shared-memory handles without removing the caches."""
        self._density_tile = None
        if self._density_shm is not None:
            self._density_shm.close()
            self._density_shm = None
        self._tile = None
        if self._shm is not None:
            self._shm.close()
            self._shm = None

    def unlink(self) -> None:
        """Remove the ordinary and percentile caches owned by the server."""
        self.close()
        for name in (self.shm_name, self.density_shm_name):
            if name is None:
                continue
            try:
                temp_shm = SharedMemory(name=name)
                try:
                    temp_shm.unlink()
                finally:
                    temp_shm.close()
            except FileNotFoundError:
                pass

    @property
    def tile(self) -> np.ndarray:
        if self._tile is None:
            raise RuntimeError(f"NoiseProvider '{self.shm_name}' accessed before attach_shm().")
        return self._tile

    @property
    def h(self) -> int:
        return self.shape[0]

    @property
    def w(self) -> int:
        return self.shape[1]

    def window_noise(self, window, *, row_off=0, col_off=0, scale_override=None) -> np.ndarray:
        h, w = int(window.height), int(window.width)

        # Always modulo against the core (2048)
        # This ensures r0/c0 are always in the safe [0-2047] range
        r0 = (int(window.row_off) + int(row_off)) % CORE_NOISE_SIZE
        c0 = (int(window.col_off) + int(col_off)) % CORE_NOISE_SIZE

        # If a tile is 384 wide and starts at 2000,
        # it will look ahead into indices 2000 to 2384.
        # Since the buffer is 2560 wide, this is a safe, contiguous slice.
        return self.tile[r0: r0 + h, c0: c0 + w]
