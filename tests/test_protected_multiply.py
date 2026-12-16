"""Regression tests for surface-aware illumination protection."""
from types import SimpleNamespace

import numpy as np
import pytest

from landweaverserver.common.errors import JobError
from landweaverserver.contract.schema import BLEND_OPS
from landweaverserver.render.compositing_library import CompositingLibrary, COMPOSITING_REGISTRY
from landweaverserver.render.pixel_trace import NEUTRAL_FACTORS


def apply(rgb, factor, *, op='protected_multiply', **params):
    """Run an operation with independent Float32 RGB and factor arrays."""
    rgb = np.asarray(rgb, dtype=np.float32)
    factor = np.broadcast_to(np.asarray(factor, dtype=np.float32), (*rgb.shape[:2], 1)).copy()
    buffers = {'canvas': rgb.copy()}
    spec = SimpleNamespace(buffer='canvas', factor='hillshade', params=params)
    getattr(CompositingLibrary, op)(buffers, {}, {}, factor, spec,
                                   SimpleNamespace(target_shape=rgb.shape[:2]))
    np.testing.assert_array_equal(buffers['canvas'].shape, rgb.shape)
    return buffers['canvas']


RGB = np.array([[[240, 240, 240], [150, 150, 150], [80, 80, 80], [30, 30, 30], [0, 0, 0],
                 [65, 85, 55], [190, 185, 175]]], dtype=np.float32)


def luma(rgb):
    return rgb @ np.array([.2126, .7152, .0722], dtype=np.float32)


@pytest.mark.parametrize('tint', [None, [128, 128, 128], [213, 223, 230], [255, 0, 0]])
def test_endpoints(tint):
    params = {} if tint is None else {'tint': tint}
    ordinary = apply(RGB, .2, op='multiply', **params)
    np.testing.assert_array_equal(apply(RGB, .2, min_brightness=0, **params), ordinary)
    np.testing.assert_array_equal(apply(RGB, .2, min_brightness=1, **params), RGB)
    np.testing.assert_array_equal(apply(RGB, 1, min_brightness=.16, **params), RGB)


def test_surface_aware_floor():
    result = apply(RGB, .2, min_brightness=40/255)
    np.testing.assert_allclose(result[0, :5, 0], [48, 40, 40, 30, 0], atol=1e-5)
    np.testing.assert_allclose(luma(result), np.maximum(luma(RGB)*.2, np.minimum(luma(RGB), 40)), atol=1e-5)
    np.testing.assert_allclose(result[0, 5] / RGB[0, 5], np.full(3, result[0, 5, 0]/65), atol=1e-6)
    assert result.dtype == np.float32


@pytest.mark.parametrize('tint', [[213,223,230], [255,0,0], [0,255,0]])
def test_tinted_floor(tint):
    rng = np.random.default_rng(23)
    rgb = rng.uniform(0,255,(20,30,3)).astype(np.float32)
    factor = rng.uniform(0,1,(20,30,1)).astype(np.float32)
    result = apply(rgb, factor, min_brightness=.16, tint=tint)
    original, shaded = luma(rgb), luma(result)
    assert np.all(shaded >= np.minimum(original, .16*255)-3e-5)
    assert np.all(shaded <= original+3e-5)
    np.testing.assert_array_equal(result[original <= .16*255], rgb[original <= .16*255])
    assert np.all((result >= 0) & (result <= 255))
    np.testing.assert_array_equal(result[:, :10], apply(rgb[:, :10], factor[:, :10], min_brightness=.16, tint=tint))


@pytest.mark.parametrize('params', [{}, {'min_brightness': -1}, {'min_brightness': np.nan},
                                  {'min_brightness': 1.1}, {'min_brightness': .2, 'other': 0},
                                  {'min_brightness': 1, 'tint': [0,0,0]}])
def test_invalid_configuration(params):
    with pytest.raises(JobError):
        apply(RGB, .2, **params)


@pytest.mark.parametrize('factor', [-.1, 1.1, np.nan])
def test_invalid_factor(factor):
    with pytest.raises(JobError):
        apply(RGB, factor, min_brightness=.2)


def test_registration():
    assert 'protected_multiply' in BLEND_OPS
    metadata = COMPOSITING_REGISTRY['protected_multiply']
    assert metadata.required_attrs == ['buffer', 'factor']
    assert metadata.required_params == ['min_brightness']
    assert NEUTRAL_FACTORS['protected_multiply'] == 1


def test_pipeline_integration(tmp_path):
    """Dispatch the registered op and record its factor and RGB in Pixel Trace."""
    import json
    from rasterio.windows import Window
    from landweaverserver.common.keys import BlendSpec
    from landweaverserver.render.compositing_engine import CompositingEngine
    from landweaverserver.render.pixel_trace import PixelTrace

    pipeline = [BlendSpec(op='create_buffer', name='Canvas', input_surfaces=['land']),
                BlendSpec(op='protected_multiply', name='Shade', factor='hillshade',
                          params={'min_brightness': 40/255}),
                BlendSpec(op='output_buffer', name='Output')]
    path = tmp_path / 'trace.json'
    trace = PixelTrace((1, 0), Window(0, 0, RGB.shape[1], 1), path)
    result = CompositingEngine().run_pipeline({'land': RGB.copy()},
        {'hillshade': np.full(RGB.shape[:2], .2, dtype=np.float32)}, pipeline, trace=trace)
    np.testing.assert_array_equal(result[0, 0, :5], [48, 40, 40, 30, 0])
    step = json.loads(path.read_text())['pipeline'][1]
    assert step['op'] == 'protected_multiply' and step['active']
    assert step['factor'] == pytest.approx(.2)
