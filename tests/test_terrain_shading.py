"""Regression tests for full-range terrain illumination."""
from types import SimpleNamespace

import numpy as np
import pytest

from landweaverserver.common.errors import JobError
from landweaverserver.contract.schema import FACTOR_PARAM_SCHEMAS
from landweaverserver.render.factor_library import FactorLibrary


def shade(s1, s2, *, masks=None, **overrides):
    """Evaluate the registered factor with normalized test inputs."""
    sources = {'s1': np.array([s1], dtype=np.float32),
               's2': np.array([s2], dtype=np.float32)}
    params = dict(s1_strength=1.0, s2_strength=1.0, gamma=1.0,
                  blend_mode='darken', input_scale=1.0)
    params.update(overrides)
    ctx = SimpleNamespace(spec=SimpleNamespace(sources=list(sources), params=params), tmr=None)
    return FactorLibrary.terrain_shading(sources, masks or {}, 'hillshade', ctx)


@pytest.mark.parametrize('mode', ['darken', 'multiply'])
@pytest.mark.parametrize('gamma', [0.1, 0.5, 1.0, 2.0, 6.0])
def test_full_range_gamma(mode, gamma):
    s1, s2 = [0, .2, .4, .7, 1], [0, .8, .6, .9, 1]
    mixed = np.minimum(s1, s2) if mode == 'darken' else np.multiply(s1, s2)
    actual = shade(s1, s2, blend_mode=mode, gamma=gamma)
    np.testing.assert_allclose(actual.ravel(), mixed ** gamma, rtol=2e-6)
    assert actual.dtype == np.float32 and actual.shape == (1, 5, 1)
    assert actual[0, 0, 0] == 0 and actual[0, -1, 0] == 1


@pytest.mark.parametrize('mode', ['darken', 'multiply'])
def test_neutral_sources(mode):
    masks = {key: np.zeros((1, 3), dtype=np.float32) for key in ('s1', 's2')}
    values = [0, np.nan, 1]
    for result in (shade(values, values, masks=masks, blend_mode=mode),
                   shade(values, values, s1_strength=0, s2_strength=0, blend_mode=mode)):
        np.testing.assert_array_equal(result, np.ones((1, 3, 1), dtype=np.float32))


def test_independent_strengths():
    np.testing.assert_allclose(shade([.2], [.4], s1_strength=.5, s2_strength=.25,
                                     blend_mode='multiply').ravel(), [.6 * .85])


@pytest.mark.parametrize('overrides', [dict(gamma=0), dict(gamma=6.1), dict(gamma=np.nan),
                                     dict(shadow_strength=2), dict(min_brightness=.2),
                                     dict(input_scale=np.inf), dict(unknown=1)])
def test_invalid_params(overrides):
    with pytest.raises(JobError):
        shade([.5], [.5], **overrides)


def test_schema():
    rules = FACTOR_PARAM_SCHEMAS['terrain_shading']
    assert set(rules) == {'s1_strength', 's2_strength', 'gamma', 'shadow_floor', 'blend_mode', 'input_scale'}
    assert rules['gamma']['required'] and rules['gamma']['min'] == .1 and rules['gamma']['max'] == 6
