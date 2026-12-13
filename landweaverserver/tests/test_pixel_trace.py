"""Pixel Trace geometry, capture and real compositing regression tests."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

import numpy as np
from affine import Affine
from rasterio.crs import CRS
from rasterio.warp import transform
from rasterio.windows import Window

from landweaverserver.common.keys import BlendSpec
from landweaverserver.render.compositing_engine import CompositingEngine
from landweaverserver.render.pixel_trace import PixelTrace, contains_pixel, resolve_trace_pixel


class PixelTraceTests(unittest.TestCase):
    def test_global_pixel_resolution(self):
        """Resolve against the anchor, not the cropped preview origin."""
        anchor = SimpleNamespace(crs=CRS.from_epsg(3857), width=1024, height=1024,
                                 transform=Affine(10, 0, -13_000_000, 0, -10, 6_000_000))
        pixel = (312, 677)
        x, y = anchor.transform * (pixel[0] + .5, pixel[1] + .5)
        lon, lat = transform(anchor.crs, 'EPSG:4326', [x], [y])
        target = {'latitude': lat[0], 'longitude': lon[0]}
        self.assertEqual(resolve_trace_pixel(target, anchor, Window(256, 512, 256, 256)), pixel)
        self.assertEqual(resolve_trace_pixel(target, anchor, None), pixel)
        with self.assertRaisesRegex(ValueError, 'outside'):
            resolve_trace_pixel(target, anchor, Window(0, 0, 256, 256))
        anchor.crs = None
        with self.assertRaisesRegex(ValueError, 'CRS'):
            resolve_trace_pixel(target, anchor, None)

    def test_half_open_ownership(self):
        """Boundary pixels belong to one tile, including partial edge tiles."""
        windows = [Window(0, 0, 256, 256), Window(256, 0, 5, 256),
                   Window(0, 256, 256, 7), Window(256, 256, 5, 7)]
        for pixel in [(0, 0), (255, 255), (256, 255), (255, 256), (260, 262)]:
            with self.subTest(pixel=pixel):
                self.assertEqual(sum(contains_pixel(win, pixel) for win in windows), 1)
        self.assertFalse(any(contains_pixel(win, (261, 262)) for win in windows))

    def test_neighborhood_clipping_and_nonfinite(self):
        """Preserve positions, float values, and bounds without reading halo."""
        arr = np.full((4, 4, 3), 99, dtype=np.float32)
        arr[:2, :2] = (1.25, -3.5, 300.75)
        arr[0, 0, 1] = np.nan
        trace = PixelTrace((11, 21), Window(10, 20, 2, 2), Path('unused'))
        samples = trace.sample(arr)
        self.assertEqual(samples, [[None, [1.25, -3.5, 300.75], None],
                                   [[1.25, -3.5, 300.75], [1.25, -3.5, 300.75], None],
                                   [None, None, None]])
        arr[:] = 0
        self.assertEqual(samples[1][1], [1.25, -3.5, 300.75])

    def test_single_pixel_tile(self):
        trace = PixelTrace((8, 9), Window(8, 9, 1, 1), Path('unused'))
        self.assertEqual(trace.sample(np.array([[[1, 2, 3]]])),
                         [[None, None, None], [None, [1, 2, 3], None], [None, None, None]])

    def test_real_pipeline_and_final_conversion(self):
        """Tracing preserves output and records only executed RGB operations."""
        a = np.full((4, 5, 3), (10.5, 20.25, 300.5), dtype=np.float32)
        b = np.full((4, 5, 3), (20.5, 30.25, 320.5), dtype=np.float32)
        surfaces = {'a': a, 'b': b, 'unused': b.copy()}
        factors = {'f': np.full((4, 5), .5, dtype=np.float32)}
        pipeline = [
            BlendSpec(op='blend_surfaces', name='Surface', input_surfaces=['a', 'b'],
                      output_surface='mixed', factor='f'),
            BlendSpec(op='create_buffer', name='Canvas', input_surfaces=['mixed']),
            BlendSpec(op='create_buffer', name='Humid', buffer='humid', input_surfaces=['a']),
            BlendSpec(op='blend_overlay', name='Overlay', buffer='humid', input_surfaces=['b'], factor='f'),
            BlendSpec(op='blend_buffers', name='Merge', merge_buffer='humid', factor='f'),
            BlendSpec(op='adjust_tone', name='Disabled', enabled=False),
            BlendSpec(op='output_buffer', name='Output', buffer='humid'),
            BlendSpec(op='create_buffer', name='After output', input_surfaces=['unused']),
        ]
        expected = CompositingEngine().run_pipeline(surfaces, factors, pipeline)
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'pixel_trace.json'
            trace = PixelTrace((101, 202), Window(100, 200, 5, 4), path)
            output = CompositingEngine().run_pipeline(surfaces, factors, pipeline, trace=trace)
            np.testing.assert_array_equal(output, expected)
            result = json.loads(path.read_text())
        self.assertEqual(result['pixel'], [101, 202])
        self.assertEqual(set(result['surfaces']), {'a', 'b', 'mixed'})
        self.assertEqual([r['name'] for r in result['pipeline']],
                         ['Surface', 'Canvas', 'Humid', 'Overlay', 'Merge', 'Output'])
        self.assertEqual(result['pipeline'][0]['surface'], 'mixed')
        self.assertEqual(result['pipeline'][1]['buffer'], 'canvas')
        self.assertEqual(result['pipeline'][2]['rgb'][1][1], [10.5, 20.25, 300.5])
        self.assertEqual(result['pipeline'][-1]['buffer'], 'humid')
        self.assertEqual(result['pipeline'][-1]['rgb'][1][1], output[:, 2, 1].tolist())
        self.assertEqual(result['pipeline'][-1]['rgb'][1][1], [16, 25, 255])
        np.testing.assert_array_equal(a, np.full((4, 5, 3), (10.5, 20.25, 300.5), dtype=np.float32))


if __name__ == '__main__':
    unittest.main()
