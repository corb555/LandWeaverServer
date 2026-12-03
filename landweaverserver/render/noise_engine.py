"""Generate and manage shared-memory caches for production noise."""

import concurrent.futures
from copy import deepcopy
import hashlib
from datetime import datetime
from multiprocessing.shared_memory import SharedMemory
from typing import Any, Dict, Optional

import numpy as np

from landweaverserver.render.noise_library import (
    CORE_NOISE_SIZE, DEFAULT_NOISE_SEED, MAX_RENDER_TILE_SIZE,
    NOISE_DTYPE, PERIODIC_PADDING_SIZE, NoiseParams, NoiseProvider,
    generate_noise_profile, generate_fbm_noise_tile, noise_statistics,
    calibrate_density_noise,
)

_NOISE_SHM_PREFIX_CHARS = 8
_NOISE_SHM_HASH_CHARS = 8

def noise_shm_name(noise_id: str) -> str:
    """Return the stable, compact shared-memory name for a noise profile.

    The readable prefix helps with diagnostics, while the hash distinguishes
    identifiers that share the same leading characters.

    Args:
        noise_id: Unique configured identifier for the noise profile.

    Returns:
        A deterministic shared-memory segment name.
    """
    name_prefix = noise_id[:_NOISE_SHM_PREFIX_CHARS]
    name_hash = hashlib.sha1(noise_id.encode("utf-8")).hexdigest()[:_NOISE_SHM_HASH_CHARS]
    return f"lw_n_{name_prefix}_{name_hash}"


class NoiseEngine:
    """Generate seamless, multi-scale, spatially correlated noise for terrain rendering.

    The noise engine creates continuous random raster fields with smooth, irregular
    spatial patterns. These patterns resemble organic patches, mottling, and broad
    variations used to introduce natural-looking irregularity into rendered maps.

    Noise profiles blend multiple spatial scales to pair fine textures with broad
    structures. Each scale is generated independently and summed according to its
    configured weight. Periodic sampling ensures seamless rendering across tile
    boundaries.

    Args:
        cfg: Configuration provider exposing ``get_global(name, default)``.
        profiles: Mapping of noise profile identifiers to configurations.
        create_shm: Whether this process creates and owns shared-memory
            caches. Workers use existing caches as consumers.

    Configuration:
        sigmas:
            Spatial scales of the noise layers, in pixels. Small values
            produce fine texture; large values produce broad patterns.
            Each value corresponds to a weight.

        weights:
            Relative strength of each noise layer, in the same order
            as ``sigmas``. Larger values emphasize that scale.
            Nonpositive values disable the corresponding layer.

        stretch:
            Vertical and horizontal scale multipliers, specified as
            ``[vertical, horizontal]``. ``[1, 1]`` produces rounded,
            isotropic patterns. Unequal values elongate features
            along the corresponding direction.

        normalize:
            Optional fixed-amplitude normalization of the complete production
            field. Defaults to false for legacy profiles.

        seed_offset:
            Offset added to the global random seed. Changes the
            pattern while preserving its scale, shape, and balance.
            Use different offsets for independent profiles.

    Raises:
        ValueError: If padding is insufficient for seamless tile sampling.
    """

    def __init__(self, cfg, profiles: Dict[str, Any], create_shm: bool = False):
        self.previous_ts: Optional[datetime] = None
        self.profiles = profiles
        self.density_ids = self.required_density_ids(cfg)
        self.profile_signature = self.cache_signature(cfg)

        # Render windows may cross a core boundary. The periodic padding must
        # therefore remain larger than the largest render tile.
        self.core_size = CORE_NOISE_SIZE
        self.pad_size = PERIODIC_PADDING_SIZE
        if self.pad_size <= MAX_RENDER_TILE_SIZE:
            raise ValueError("noise padding must be larger than the maximum render tile")
        padded_size = self.core_size + self.pad_size
        self.padded_shape = (padded_size, padded_size)

        self.providers: Dict[str, NoiseProvider] = {}
        base_seed = cfg.get_global("seed", DEFAULT_NOISE_SEED)

        # Register descriptors before allocation so failure cleanup can reclaim
        # any segments already created by concurrent generation.
        for noise_id in profiles:
            self.providers[noise_id] = NoiseProvider(
                shm_name=noise_shm_name(noise_id), shape=self.padded_shape,
                dtype=NOISE_DTYPE,
                density_shm_name=self.density_cache_name(noise_id)
                if noise_id in self.density_ids else None,
            )

        if create_shm:
            # The validated YAML mapping carries generation options that older
            # typed profile objects do not expose. Use the same factory input
            # as the Noise tab, retaining the existing active profile selection.
            raw_profiles = cfg.get_global("noise_profiles", {})
            try:
                self._create_profile_caches(base_seed, raw_profiles)
            except Exception:
                self.cleanup(unlink=True)
                raise

    @staticmethod
    def required_density_ids(cfg) -> frozenset[str]:
        """Find configured profiles that require percentile sampling."""
        ids: set[str] = set()
        for spec in cfg.factors:
            if spec.op != "density":
                continue
            params = getattr(spec, "params", {}) or {}
            noise_id = params.get("noise_id")
            if noise_id:
                ids.add(noise_id)
            micro_noise_id = params.get("micro_noise_id")
            if micro_noise_id:
                ids.add(micro_noise_id)
        return frozenset(ids)

    @staticmethod
    def cache_signature(cfg) -> tuple:
        """Identify noise generation inputs independently of factor tuning."""
        return (cfg.get_global("seed", DEFAULT_NOISE_SEED),
                deepcopy(cfg.get_global("noise_profiles", {})),
                NoiseEngine.required_density_ids(cfg))

    @staticmethod
    def density_cache_name(noise_id: str) -> str:
        """Return a distinct, compact name for a percentile cache."""
        return noise_shm_name(noise_id).replace("lw_n_", "lw_d_", 1)

    def _create_profile_caches(self, base_seed: int, raw_profiles: dict[str, Any]) -> None:
        """Generate all configured noise profiles concurrently.

        Runs FFT-based generation in a :class:`concurrent.futures.ThreadPoolExecutor`
        to overlap CPU-bound synthesis and memory allocation across available
        cores before rendering tasks commence.

        Why Use Shared-Memory Caching?
        ------------------------------
        Generating multi-octave FFT fields at high resolutions (such as 2048x2048)
        involves significant floating-point arithmetic. Rather than having each
        rendering worker independently generate identical noise fields or transfer
        large NumPy arrays via inter-process communication (IPC) serialization/pickling,
        the owner process populates an OS-level shared-memory segment once. Worker
        processes then map directly to the raw memory buffer, allowing sub-millisecond
        zero-copy slicing across arbitrarily many worker threads or processes.

        Periodic Padding for Tile Stitching:
        -----------------------------------
        When rendering map/raster tiles that cross the core noise boundary, sampling
        logic would normally need expensive modulus operations or piecewise assembly.
        This engine writes periodic padding (sized larger than ``MAX_RENDER_TILE_SIZE``)
        directly into the shared buffer, allowing spatial workers to perform contiguous,
        out-of-bounds array slices without wrapping math or seam artifacts.

        Args:
            base_seed: Global master seed shared by all profiles. Each profile
                adds its own configured offset to ensure uncorrelated outputs.
            raw_profiles: Validated profile definitions from the saved configuration.
        """
        with concurrent.futures.ThreadPoolExecutor() as executor:
            cache_jobs = [
                executor.submit(self._generate_and_cache_profile, noise_id,
                                raw_profiles.get(noise_id, profile), base_seed)
                for noise_id, profile in self.profiles.items()]
            # Resolve every future so generation failures cannot be hidden.
            statistics = [cache_job.result()
                          for cache_job in concurrent.futures.as_completed(cache_jobs)]

        if statistics:
            self._print_profile_statistics(statistics)

    @staticmethod
    def _print_profile_statistics(statistics: list[tuple[str, tuple[float, ...]]]) -> None:
        """Print one consolidated table of completed production core statistics.

        Args:
            statistics: Profile names and min, max, mean, standard deviation,
                and lower/upper percentile values, before periodic padding.
        """
        name_width = max(len("Profile"), max(len(name) for name, _ in statistics))
        headings = ("Min", "Max", "Mean", "Std", "P05", "P95")
        header = f"{'Profile':<{name_width}} " + " ".join(f"{label:>9}" for label in headings)
        lines = ["[NoiseEngine] Production noise profile statistics",
                 header, "-" * len(header)]
        for name, values in sorted(statistics):
            lines.append(f"{name:<{name_width}} " + " ".join(f"{value:9.5f}" for value in values))
        print("\n".join(lines), flush=True)

    def _generate_and_cache_profile(
            self, noise_id: str, profile: Any, base_seed: int, ) -> tuple[str, tuple[float, ...]]:
        """Generate one profile and store its padded tile in shared memory.

        This method synthesizes the raw multi-octave tile, applies a secondary
        toroidal roll-mix to destroy macro-scale symmetry, unlinks any stale
        IPC segments with the same identifier, and copies the padded data
        into an active :class:`multiprocessing.shared_memory.SharedMemory` buffer.

        Args:
            noise_id: Configured unique profile identifier.
            profile: Object containing octave scales (``sigmas``), amplitudes
                (``weights``), aspect stretch factors (``stretch``), and seed delta.
            base_seed: Global seed to combine with the profile seed offset.

        Returns:
            Profile name and statistics of the complete unpadded production field.
        """
        shared_memory_name = noise_shm_name(noise_id)

        params = NoiseParams.from_profile(
            profile, base_seed=base_seed, shape=(self.core_size, self.core_size),
        )
        mixed_tile = generate_noise_profile(params)
        statistics = noise_statistics(mixed_tile)

        self._cache_core(shared_memory_name, mixed_tile)
        if noise_id in self.density_ids:
            self._cache_core(self.density_cache_name(noise_id),
                             calibrate_density_noise(mixed_tile))
        return noise_id, statistics

    def _cache_core(self, name: str, core: np.ndarray) -> None:
        """Write one ordinary or calibrated core with periodic padding."""
        self._remove_existing_cache(name)
        size = int(np.prod(self.padded_shape)) * np.dtype(NOISE_DTYPE).itemsize
        shared_memory = SharedMemory(create=True, size=size, name=name)
        try:
            shared_array = np.ndarray(self.padded_shape, dtype=NOISE_DTYPE,
                                      buffer=shared_memory.buf)
            self._write_periodic_padding(shared_array, core)
            del shared_array
        finally:
            shared_memory.close()

    @staticmethod
    def _remove_existing_cache(shared_memory_name: str) -> None:
        """Remove a stale shared-memory cache if one is present."""
        try:
            existing_memory = SharedMemory(name=shared_memory_name)
        except FileNotFoundError:
            return

        try:
            existing_memory.unlink()
        finally:
            existing_memory.close()

    def _write_periodic_padding(
            self, shared_array: np.ndarray, core_tile: np.ndarray, ) -> None:
        """Copy a core tile and its wrapped border into the cache buffer.

        Constructs a toroidal buffer layout:
        ```
        +-------------------------+-------------------------+
        |  Core Tile              | Left edge copied here   |
        |  [core_size, core_size] | [core_size, pad_size]   |
        +-------------------------+-------------------------+
        |  Top edge copied here   | Top-left corner copy    |
        |  [pad_size, core_size]  | [pad_size, pad_size]    |
        +-------------------------+-------------------------+
        ```
        This layout guarantees that any window of size <= ``pad_size`` starting
        within ``core_size`` can be sliced as a contiguous 2D block without
        index wrapping.
        """
        core_size = self.core_size
        padding_size = self.pad_size

        shared_array[:core_size, :core_size] = core_tile
        shared_array[:core_size, core_size:] = core_tile[:, :padding_size]
        shared_array[core_size:, :core_size] = core_tile[:padding_size, :]
        shared_array[core_size:, core_size:] = core_tile[:padding_size, :padding_size,]

    def attach_providers_shm(self) -> None:
        """Attach every provider handle during a worker's process switch.

        Must be called inside worker subprocesses before attempting to slice
        or read noise arrays.
        """
        for provider in self.providers.values():
            provider.attach_shm()

    def detach_providers_shm(self) -> None:
        """Close every provider handle during worker job finalization."""
        for provider in self.providers.values():
            provider.close()

    def get(self, noise_id: str) -> Optional[NoiseProvider]:
        """Return the provider registered for a noise profile, if present.

        Args:
            noise_id: Configured profile identifier.

        Returns:
            The matching :class:`NoiseProvider`, or ``None`` if unrecognized.
        """
        return self.providers.get(noise_id, None)

    def cleanup(self, unlink: bool = False) -> None:
        """Release all noise-provider shared-memory resources.

        Args:
            unlink: If ``True``, mark the OS-level shared-memory segments for
                immediate destruction. This must only be invoked by the root
                orchestrator during system shutdown. Workers must pass ``False``
                to close their local handles without destroying the underlying
                buffer for sibling processes.
        """
        for provider in list(self.providers.values()):
            try:
                if unlink:
                    provider.unlink()
                else:
                    provider.close()
            except FileNotFoundError:
                # Another owner may already have removed the shared segment.
                pass
            except Exception as exc:
                # Cleanup is intentionally best effort so one broken provider
                # does not prevent the remaining handles from being released.
                print("⚠️ NoiseEngine cleanup warning for "
                      f"'{provider.shm_name}': {exc}")

        self.providers.clear()

    def showtime(self, msg: str) -> None:
        """Print a timestamp and elapsed time for an informal diagnostic step.

        Args:
            msg: Description of the event being timed.
        """
        now = datetime.now()
        formatted_time = now.strftime("%H:%M:%S.%f")[:-3]
        if self.previous_ts is None:
            print(f"{formatted_time} {msg}")
        else:
            elapsed = now - self.previous_ts
            print(f"{formatted_time} {msg}. Elapsed: {elapsed}")
        self.previous_ts = now
