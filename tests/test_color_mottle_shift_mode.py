"""Regression coverage for explicit surface color mottle modes."""
import unittest

import numpy as np

from landweaverserver.common.errors import JobError
from landweaverserver.common.keys import SurfaceModifierSpec
from landweaverserver.contract.schema import MODIFIERS_SCHEMA, THEME_FACTORS_SCHEMA
from landweaverserver.render.surface_library import color_mottle


class ColorMottleShiftModeTests(unittest.TestCase):
    def apply_mode(self, mode, values, vector=(-30, 15, 0)):
        noise = np.array([values], dtype=np.float32)[..., None]
        noise.setflags(write=False)
        original = noise.copy()
        img = np.full((1, len(values), 3), 100, dtype=np.float32)
        profile = SurfaceModifierSpec(30, (-1, .5, 0), "test", shift_mode=mode)
        self.assertIs(color_mottle(img, noise, profile, np.array(vector, dtype=np.float32)), img)
        np.testing.assert_array_equal(noise, original)
        return img

    def test_balanced(self):
        np.testing.assert_array_equal(self.apply_mode("balanced", [-.5, 0, .5]),
                                      [[[130, 85, 100], [100, 100, 100], [70, 115, 100]]])

    def test_directional(self):
        np.testing.assert_array_equal(self.apply_mode("directional", [-.5, 0, .5]),
                                      [[[100, 100, 100], [85, 107.5, 100], [70, 115, 100]]])

    def test_omitted_preserves_legacy(self):
        np.testing.assert_array_equal(self.apply_mode(None, [-.5, 0, .5]),
                                      [[[115, 92.5, 100], [100, 100, 100], [85, 107.5, 100]]])

    def test_bounded_modes(self):
        for mode in ("balanced", "directional"):
            np.testing.assert_array_equal(self.apply_mode(mode, [-2, 2]),
                                          self.apply_mode(mode, [-.5, .5]))

    def test_zero_shift(self):
        for mode in (None, "balanced", "directional"):
            np.testing.assert_array_equal(self.apply_mode(mode, [-.5, 0, .5], (0, 0, 0)),
                                          np.full((1, 3, 3), 100))

    def test_invalid_mode(self):
        for mode in ("positive", "centered", "one_sided"):
            with self.subTest(mode=mode), self.assertRaises(JobError):
                self.apply_mode(mode, [0])

    def test_schema(self):
        field = MODIFIERS_SCHEMA["shift_mode"]
        self.assertEqual(field["allowed"], ["directional", "balanced"])
        self.assertFalse(field["required"])
        self.assertNotIn("default", field)
        self.assertNotIn("shift_mode", THEME_FACTORS_SCHEMA)


if __name__ == "__main__":
    unittest.main()
