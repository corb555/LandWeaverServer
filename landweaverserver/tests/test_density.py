"""Tests for continuous canopy opacity and noise calibration."""
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from multiprocessing.shared_memory import SharedMemory
import pickle
from uuid import uuid4

import numpy as np
from rasterio.windows import Window

from landweaverserver.common.errors import JobError
from landweaverserver.render.factor_library import FactorLibrary, _density_cluster_opacity
from landweaverserver.render.noise_library import (
    NoiseProvider, CORE_NOISE_SIZE, calibrate_density_noise,
)
from landweaverserver.render.noise_engine import NoiseEngine


class DensityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Reproducible nonuniform noise tests empirical percentile mapping.
        rng = np.random.default_rng(42)
        core = rng.normal(size=(CORE_NOISE_SIZE, CORE_NOISE_SIZE)).astype(np.float32)
        cls.provider = NoiseProvider('test', core.shape, core.dtype)
        cls.provider._tile = core
        cls.provider._density_tile = calibrate_density_noise(core)

    def evaluate(self, density, **overrides):
        params = dict(zero_at=0, full_at=1, noise_id='test', cluster_sharpness=5)
        all_valid = overrides.pop("all_valid", False)
        params.update(overrides)
        data = np.full((384, 384), density, dtype=np.float32)
        mask = np.ones_like(data)
        if not all_valid:
            mask[0, 0] = 0
        ctx = SimpleNamespace(spec=SimpleNamespace(params=params, sources=['source']),
                              noises={'test': self.provider}, tmr=None,
                              window=Window(0, 0, 384, 384))
        return FactorLibrary.density({'source': data}, {'source': mask}, 'test', ctx)

    def test_coverage(self):
        for density in (0.1, 0.3, 0.5, 0.9):
            with self.subTest(density=density):
                result = self.evaluate(density)
                self.assertAlmostEqual(float(result.mean()), density, delta=0.008)
                self.assertEqual(result.shape, (384, 384, 1))
                self.assertEqual(result.dtype, np.float32)
                self.assertEqual(result[0, 0, 0], 0)

    def test_endpoints(self):
        self.assertTrue(np.all(self.evaluate(0) == 0))
        self.assertTrue(np.all(self.evaluate(1)[1:] == 1))

    def test_continuous_baseline_and_clusters(self):
        np.testing.assert_allclose(self.evaluate(0.3, cluster_sharpness=0)[1:], 0.3)
        result = self.evaluate(0.3, cluster_sharpness=5)
        self.assertTrue(np.any((result > 0) & (result < 1)))
        self.assertGreater(float(result.std()), 0.1)

    def test_overlapping_noise_windows(self):
        first = self.provider.density_noise(Window(0, 0, 100, 100))
        second = self.provider.density_noise(Window(50, 50, 100, 100))
        np.testing.assert_array_equal(first[50:, 50:], second[:50, :50])
        first_alpha = _density_cluster_opacity(np.full_like(first, 0.3), first, 5)
        second_alpha = _density_cluster_opacity(np.full_like(second, 0.3), second, 5)
        np.testing.assert_array_equal(first_alpha[50:, 50:], second_alpha[:50, :50])

    def test_invalid_parameters(self):
        for override in ({'full_at': 0}, {'cluster_sharpness': -1},
                         {'cluster_sharpness': 101}, {'cluster_sharpness': float('nan')},
                         {'noise_id': 'missing'}, {'presence_strength': 1},
                         {'micro_noise_id': 'test'}, {'blur_px': 1}):
            with self.subTest(override=override), self.assertRaises(JobError):
                self.evaluate(0.5, **override)

    def test_endpoint_and_baseline_windows_skip_noise(self):
        with patch.object(NoiseProvider, "density_noise") as noise:
            self.assertTrue(np.all(self.evaluate(0) == 0))
            self.assertTrue(np.all(self.evaluate(1, all_valid=True) == 1))
            self.assertEqual(self.evaluate(1)[0, 0, 0], 0)
            np.testing.assert_allclose(self.evaluate(0.3, cluster_sharpness=0)[1:], 0.3)
            noise.assert_not_called()

    def test_calibrated_mean_and_monotonicity(self):
        noise = ((np.arange(16384, dtype=np.float32) + 0.5) / 16384)[None, :]
        densities = (0, 0.0001, 0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99, 0.9999, 1)
        for sharpness in (0, 0.01, 0.3, 1, 2, 5, 15, 100):
            previous = np.zeros_like(noise)
            for density in densities:
                with self.subTest(sharpness=sharpness, density=density):
                    alpha = _density_cluster_opacity(np.full_like(noise, density), noise, sharpness)
                    self.assertAlmostEqual(float(alpha.mean()), density, delta=2e-6)
                    self.assertTrue(np.all(alpha >= previous - 1e-5))
                    self.assertTrue(np.all((alpha >= 0) & (alpha <= 1)))
                    previous = alpha

    def test_nodata_and_source_range(self):
        raw = np.array([[0, 20, 40, 60, 100, np.nan, 40]], dtype=np.float32)
        mask = np.ones_like(raw)
        mask[0, -1] = 0
        ctx = SimpleNamespace(spec=SimpleNamespace(params=dict(zero_at=20, full_at=60,
                              noise_id='test', cluster_sharpness=0), sources=['source']),
                              noises={'test': self.provider}, tmr=None, window=None)
        result = FactorLibrary.density({'source': raw}, {'source': mask}, 'test', ctx)
        np.testing.assert_array_equal(result[..., 0], [[0, 0, 0.5, 1, 1, 0, 0]])

    def test_shared_cache_sampling_and_cleanup(self):
        noise_id = "test_" + uuid4().hex
        profile = dict(sigmas=[2.0], weights=[1.0], normalize=True)
        definitions = dict(seed=42, noise_profiles={noise_id: profile})
        cfg = SimpleNamespace(get_global=definitions.get, factors=[
            SimpleNamespace(op="density", params={"noise_id": noise_id})])
        owner = NoiseEngine(cfg, {noise_id: profile}, create_shm=True)
        worker = NoiseEngine(cfg, {noise_id: profile})
        try:
            worker.attach_providers_shm()
            provider = worker.get(noise_id)
            core = provider.tile[:CORE_NOISE_SIZE, :CORE_NOISE_SIZE]
            expected = calibrate_density_noise(core)
            window = Window(CORE_NOISE_SIZE - 10, CORE_NOISE_SIZE - 12, 20, 24)
            rows = np.arange(CORE_NOISE_SIZE - 12, CORE_NOISE_SIZE + 12) % CORE_NOISE_SIZE
            cols = np.arange(CORE_NOISE_SIZE - 10, CORE_NOISE_SIZE + 10) % CORE_NOISE_SIZE
            with patch("numpy.interp", side_effect=AssertionError("per-tile interpolation")):
                np.testing.assert_array_equal(provider.density_noise(window),
                                              expected[np.ix_(rows, cols)])
            restored = pickle.loads(pickle.dumps(provider))
            try:
                restored.attach_shm()
                np.testing.assert_array_equal(restored.density_noise(window),
                                              provider.density_noise(window))
            finally:
                restored.close()
            del core
            names = (provider.shm_name, provider.density_shm_name)
        finally:
            worker.cleanup()
            owner.cleanup(unlink=True)
        for name in names:
            with self.assertRaises(FileNotFoundError):
                SharedMemory(name=name)

    def test_cache_signature_ignores_density_tuning(self):
        definitions = dict(seed=42, noise_profiles={"test": {"sigmas": [2]}, "micro": {"sigmas": [1]}})
        factor = SimpleNamespace(op="density", params={"noise_id": "test", "cluster_sharpness": 5})
        cfg = SimpleNamespace(get_global=definitions.get, factors=[factor])
        original = NoiseEngine.cache_signature(cfg)
        factor.params["cluster_sharpness"] = 10
        self.assertEqual(original, NoiseEngine.cache_signature(cfg))
        factor.params["noise_id"] = "micro"
        self.assertNotEqual(original, NoiseEngine.cache_signature(cfg))
        definitions["seed"] = 43
        self.assertNotEqual(original, NoiseEngine.cache_signature(cfg))
