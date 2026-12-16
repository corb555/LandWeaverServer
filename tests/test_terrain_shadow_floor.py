"""Regression coverage for continuous terrain illumination remapping."""
from types import SimpleNamespace

import numpy as np
import pytest

from landweaverserver.common.errors import JobError
from landweaverserver.contract.schema import FACTOR_PARAM_SCHEMAS
from landweaverserver.render.factor_library import FactorLibrary


def shade(detail, broad, *, masks=None, **overrides):
    """Evaluate the registered factor with normalized source arrays."""
    sources = {key: np.atleast_2d(np.asarray(value, dtype=np.float32))
               for key, value in (("detail", detail), ("broad", broad))}
    params = dict(s1_strength=1.0, s2_strength=1.0, gamma=1.0,
                  blend_mode="multiply", input_scale=1.0)
    params.update(overrides)
    ctx = SimpleNamespace(spec=SimpleNamespace(sources=list(sources), params=params), tmr=None)
    return FactorLibrary.terrain_shading(sources, masks or {}, "hillshade", ctx)


@pytest.mark.parametrize("mode", ["multiply", "darken"])
@pytest.mark.parametrize("gamma", [.1, 1., 3.5, 6.])
def test_continuous_remapping(mode, gamma):
    detail = np.array([0., .2, .4, .7, 1.])
    broad = np.array([0., .8, .6, .9, 1.])
    combined = detail * broad if mode == "multiply" else np.minimum(detail, broad)
    actual = shade(detail, broad, blend_mode=mode, gamma=gamma, shadow_floor=.25)
    np.testing.assert_allclose(actual.ravel(), .25 + .75 * combined ** gamma, rtol=2e-6)
    assert actual.dtype == np.float32 and actual.shape == (1, 5, 1)
    assert actual.ravel()[0] == .25 and actual.ravel()[-1] == 1.


@pytest.mark.parametrize("mode", ["multiply", "darken"])
def test_neutral_default_and_endpoints(mode):
    x = np.linspace(0, 1, 256, dtype=np.float32)
    kwargs = dict(blend_mode=mode, gamma=1.8)
    expected = shade(x, x, **kwargs)
    np.testing.assert_array_equal(shade(x, x, shadow_floor=0., **kwargs), expected)
    np.testing.assert_array_equal(shade(x, x, shadow_floor=1., **kwargs), np.ones_like(expected))
    combined = x * x if mode == "multiply" else x
    np.testing.assert_allclose(expected.ravel(), combined ** 1.8, atol=2e-7)


def test_neutral_sources_and_masks():
    x = [0., .5, 1.]
    masks = {key: np.zeros((1, 3), dtype=np.float32) for key in ("detail", "broad")}
    kwargs = dict(shadow_floor=.3, gamma=2.)
    np.testing.assert_array_equal(shade(x, x, masks=masks, **kwargs), 1.)
    np.testing.assert_array_equal(shade(x, x, s1_strength=0., s2_strength=0., **kwargs), 1.)
    np.testing.assert_allclose(shade(x, x, masks={"detail": masks["detail"]}, **kwargs).ravel(),
                               .3 + .7 * np.asarray(x) ** 2.)


@pytest.mark.parametrize("strength", [.5, 1., 1.5, 2., 3.])
def test_old_curve_equivalence(strength):
    x = np.linspace(0, 1, 256, dtype=np.float32)
    actual = shade(x, np.ones_like(x), gamma=2 * strength, shadow_floor=.3)
    np.testing.assert_allclose(actual.ravel(), .3 + .7 * (x ** 2) ** strength, atol=2e-7)


def test_tonal_order_and_tile_independence():
    x = np.linspace(0, 1, 128, dtype=np.float32)
    kwargs = dict(gamma=3.5, shadow_floor=.25)
    result = shade(x, np.ones_like(x), **kwargs).ravel()
    assert np.all(np.diff(result) >= 0)
    baseline = shade(x, np.ones_like(x), gamma=1.8).ravel()
    assert result[20] > baseline[20] and result[100] < baseline[100]
    np.testing.assert_array_equal(result[:64], shade(x[:64], np.ones(64), **kwargs).ravel())
    np.testing.assert_array_equal(result[64:], shade(x[64:], np.ones(64), **kwargs).ravel())


@pytest.mark.parametrize("value", [-.01, 1.01, np.nan, np.inf, -np.inf, None, "0.2", True, [], {}])
def test_invalid_floor(value):
    with pytest.raises(JobError, match="shadow_floor"):
        shade([.5], [.5], shadow_floor=value)


def test_schema_metadata():
    rules = FACTOR_PARAM_SCHEMAS["terrain_shading"]
    floor = rules["shadow_floor"]
    assert floor["required"] is False and floor["default"] == 0.
    assert floor["min"] == 0. and floor["max"] == 1.
    assert floor["meta"]["slider_step"] == .01
    assert list(rules).index("shadow_floor") == list(rules).index("gamma") + 1
