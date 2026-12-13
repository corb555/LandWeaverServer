"""Regression tests for the terrain_shading minimum brightness contract.

Run in the LandWeaverServer environment with pytest.
"""
from types import SimpleNamespace

import numpy as np
import pytest

from landweaverserver.render.factor_library import FactorLibrary


def shade(s1, s2, *, minimum=0.4, mode='darken', strength=1.0, masks=None):
    """Evaluate the registered factor with normalized test inputs."""
    sources = {'s1': np.array([s1], dtype=np.float32),
               's2': np.array([s2], dtype=np.float32)}
    params = dict(s1_strength=1.0, s2_strength=1.0,
                  shadow_strength=strength, blend_mode=mode,
                  min_brightness=minimum, input_scale=1.0)
    ctx = SimpleNamespace(spec=SimpleNamespace(sources=list(sources), params=params), tmr=None)
    return FactorLibrary.terrain_shading(sources, masks or {}, 'hillshade', ctx)


@pytest.mark.parametrize('mode', ['darken', 'multiply'])
def test_hard_floor(mode):
    """Clip only values below the minimum, retaining the original curve."""
    s1 = [0.0, 0.3, 0.7, 0.9, 1.0]
    s2 = [0.8, 0.9, 0.9, 1.0, 1.0]
    unprotected = shade(s1, s2, minimum=0.0, mode=mode)
    protected = shade(s1, s2, mode=mode)
    np.testing.assert_array_equal(protected, np.maximum(unprotected, np.float32(0.4)))
    np.testing.assert_array_equal(protected[unprotected >= 0.4], unprotected[unprotected >= 0.4])
    assert protected.dtype == np.float32
    assert protected.shape == (1, 5, 1)


@pytest.mark.parametrize('mode', ['darken', 'multiply'])
def test_endpoints(mode):
    """Zero floor preserves the curve; unit floor or zero strength is neutral."""
    s1, s2 = [0.0, 0.5, 1.0], [0.0, 0.8, 1.0]
    mixed = np.minimum(s1, s2) if mode == 'darken' else np.multiply(s1, s2)
    np.testing.assert_allclose(shade(s1, s2, minimum=0, mode=mode).ravel(), mixed, rtol=1e-6)
    for result in (shade(s1, s2, minimum=1, mode=mode), shade(s1, s2, strength=0, mode=mode)):
        np.testing.assert_array_equal(result, np.ones((1, 3, 1), dtype=np.float32))


@pytest.mark.parametrize('mode', ['darken', 'multiply'])
def test_nodata_neutral(mode):
    """Invalid sources retain their existing neutral treatment."""
    masks = {key: np.zeros((1, 3), dtype=np.float32) for key in ('s1', 's2')}
    np.testing.assert_array_equal(shade([0, 0.5, 1], [0, 0.5, 1], mode=mode, masks=masks),
                                  np.ones((1, 3, 1), dtype=np.float32))


@pytest.mark.parametrize('mode', ['darken', 'multiply'])
@pytest.mark.parametrize('strength', [0.3, 0.5, 0.7, 1.0, 1.9, 3.0])
def test_shadow_strength_is_sole_exponent(mode, strength):
    """Apply exactly the configured exponent before the hard minimum."""
    s1, s2 = [0.0, 0.2, 0.4, 0.7, 1.0], [0.0, 0.8, 0.6, 0.9, 1.0]
    mixed = np.minimum(s1, s2) if mode == 'darken' else np.multiply(s1, s2)
    expected = np.maximum(np.power(mixed, strength), 0.42)
    actual = shade(s1, s2, minimum=0.42, mode=mode, strength=strength)
    np.testing.assert_allclose(actual.ravel(), expected, rtol=1e-6)
