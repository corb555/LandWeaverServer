from enum import StrEnum
from typing import Any

# Ceberus schema for the Render configuration used by the Server and Client
# schema.py
HEADER_KEYS = ["name", "desc", "enabled", "op", "factor", "sources", "input_surfaces",
               "output_surface", "buffer", "merge_buffer"]

# Form presentation priority convention (Cerberus meta.priority):
#    0 = primary identity / defining operation (op)
#   10 = high-priority inputs and operational fields
#  100 = ordinary fields (implicit default)
#  110 = secondary settings
#  200 = descriptions / bottom
# Lower numbers display earlier; equal priorities retain source ordering.
# These hints affect only the UI, never YAML field order or validation.

# Registry of valid builders and ops to prevent typos in YAML
FACTOR_OPS = ["mapped_signal", "density", "raw_source", "theme_composite", "categorical_mask",
    "constrained_signal", "protected_shaping", "noise_overlay", "specular_highlights",
    "proximity_power", "edge_fade", "raster_calculator", "terrain_shading" , "effective_snow_elevation", "snow_mask", "cliff_mask"]

BLEND_OPS = ["blend_surfaces", "create_buffer", "output_buffer", "blend_overlay", "blend_buffers",
             "alpha_over", "multiply", "gradient_fill", "adjust_tone", "specular_highlights"]

KEYWORDS = {"type", "required", "valuesrules", "schema", "allowed", "default", "minlength",
            "maxlength", "min", "max", "nullable", "empty"}

# -----------------------------------------------------------------------------
# Factor operation parameter schemas
# -----------------------------------------------------------------------------
#
# Factor params are operation-specific.  Do not merge these into one permissive
# params schema: doing so allows plausible-but-invalid fields (for example,
# ``sensitivity`` on ``mapped_signal``) to pass validation and then be silently
# ignored by the renderer.
#
# The configuration validator should select the schema from
# FACTOR_PARAM_SCHEMAS using the factor's ``op`` value and validate ``params``
# with unknown fields disallowed.  This also gives the error layer enough
# context to emit messages such as:
#
#     "sensitivity is not allowed for the mapped_signal op"
#
# rather than exposing Cerberus' nested internal error structure.

# Presentation metadata: GeoFramework USES panels resolve this field value.
NOISE_PROFILE_REFERENCE_META = {"references": "noise_profiles"}

# Shared mask refinement controls, independent of the selected noise profile.
MASK_COVERAGE_REDUCTION = {
    "type": "number", "required": False, "min": 0.0, "max": 1.0,
    "meta": {"tooltip": "Baseline fraction of coverage removed; independent of noise variation."},
}
MASK_NOISE_STRENGTH = {
    "type": "number", "required": False, "min": 0.0,
    "dependencies": ["coverage_reduction"],
    "meta": {"tooltip": "Signed noise multiplier. One gives 0.1 standard deviation for normalized noise at full coverage."},
}

MAPPED_SIGNAL_PARAMS = {
    "zero_at": {"type": "number", "required": True, "meta": {}},
    "full_at": {"type": "number", "required": True, "meta": {}},
    "band": {"type": "integer", "required": False, "min": 1, "meta": {}},
    "blur_px": {"type": "number", "required": False, "min": 0.0, "meta": {}},
    "noise_id": {"type": "string", "required": False, "empty": False,
                  "meta": {**NOISE_PROFILE_REFERENCE_META}},
    "coverage_reduction": MASK_COVERAGE_REDUCTION,
    "noise_strength": MASK_NOISE_STRENGTH,
    # Zero is neutral: signal**0 == 1.
    "noise_atten_power": {"type": "number", "required": False, "min": 0.0, "meta": {}}, "contrast": {
        "type": "number", "required": False, "min": 0.0, "max": 10.0,
        "meta": {},
    }, "strength": {
        "type": "number", "required": False, "min": 0.0,
        "meta": {"tooltip": (
            "Multiplies the refined signal before clipping to 0..1. "
            "Values above 1.0 amplify the signal and may cause saturation."
        )},
    }, "preserve_zero": {"type": "boolean", "required": False, "meta": {}}, "default_fill": {
        "type": "number", "required": False, "min": 0.0, "max": 1.0,
        "meta": {},
    },
}

DENSITY_PARAMS = {
    "zero_at": {"type": "number", "required": True, "meta": {}},
    "full_at": {"type": "number", "required": True, "meta": {}},
    "blur_px": {"type": "number", "required": True, "min": 0.0, "meta": {}},
    "noise_id": {"type": "string", "required": True, "empty": False,
                  "meta": {**NOISE_PROFILE_REFERENCE_META}},
    "presence_strength": {"type": "number", "required": True, "min": 0.0, "max": 1.0, "meta": {}},
    "feather": {"type": "number", "required": True, "min": 0.0, "max": 1.0, "meta": {}},
    "coverage_blur_px": {"type": "number", "required": True, "min": 0.0, "meta": {}},
    "micro_noise_id": {"type": "string", "required": False, "empty": False,
                        "meta": {**NOISE_PROFILE_REFERENCE_META}},
    "micro_strength": {"type": "number", "required": False, "min": 0.0, "max": 1.0,
                       "dependencies": ["micro_noise_id"], "meta": {}},
    "micro_feather": {"type": "number", "required": False, "min": 0.0, "max": 1.0,
                      "dependencies": ["micro_noise_id"], "meta": {}},
}

RAW_SOURCE_PARAMS = {}

THEME_COMPOSITE_PARAMS = {}

CATEGORICAL_MASK_PARAMS = {
    "label": {"type": "string", "required": False, "empty": False, "meta": {}},
}

CONSTRAINED_SIGNAL_PARAMS = {
    "noise_id": {"type": "string", "required": False, "empty": False,
                 "meta": {**NOISE_PROFILE_REFERENCE_META}},
    "jitter_amt": {"type": "number", "required": False, "min": 0.0, "meta": {}},
    "zero_at": {"type": "number", "required": False, "meta": {}},
    "fade": {"type": "number", "required": False, "min": 0.0, "meta": {}},
    "invert_signal": {"type": "boolean", "required": False, "meta": {}},
    "constraint_start": {"type": "number", "required": False, "meta": {}},
    "constraint_fade": {"type": "number", "required": False, "min": 0.0, "meta": {}},
    "constraint_bleed": {"type": "number", "required": False, "min": 0.0, "meta": {}},
}

PROTECTED_SHAPING_PARAMS = {
    "input_scale": {"type": "number", "required": False, "min": 0.000001, "meta": {}},
    "gamma": {"type": "number", "required": False, "min": 0.0, "meta": {}},
    "low_start": {"type": "number", "required": True, "min": 0.0, "max": 1.0, "meta": {}},
    "low_end": {"type": "number", "required": True, "min": 0.0, "max": 1.0, "meta": {}},
    "high_start": {"type": "number", "required": True, "min": 0.0, "max": 1.0, "meta": {}},
    "high_end": {"type": "number", "required": True, "min": 0.0, "max": 1.0, "meta": {}},
    "protect_lows": {"type": "number", "required": True, "min": 0.0, "max": 1.0, "meta": {}},
    "min_brightness": {
        "type": "number", "required": False, "min": 0.0, "max": 1.0,
        "meta": {"tooltip": (
            "Hard minimum shading multiplier (0–1). Unlike protect_lows, "
            "this guarantees a brightness floor for this shading factor. "
            "Other factors can still darken the final color."
        )},
    },
    "protect_highs": {"type": "number", "required": True, "min": 0.0, "max": 1.0, "meta": {}},
    "strength": {"type": "number", "required": False, "min": 0.0, "max": 1.0, "meta": {}},
}

NOISE_OVERLAY_PARAMS = {
    "mask_factor": {"type": "string", "required": False, "empty": False,
                    "meta": {"references": "factors"}},
    "scale": {"type": "number", "required": False, "min": 0.000001, "meta": {}},
    "intensity": {"type": "number", "required": False, "min": 0.0, "max": 1.0, "meta": {}},
}

SPECULAR_HIGHLIGHTS_PARAMS = {
    "mask_factor": {"type": "string", "required": False, "empty": False,
                    "meta": {"references": "factors"}},
    "scale": {"type": "number", "required": False, "min": 0.000001, "meta": {}},
    "floor": {"type": "number", "required": False, "min": 0.0, "max": 1.0, "meta": {}},
    "sensitivity": {"type": "number", "required": False, "min": 0.1, "meta": {}},
}

PROXIMITY_POWER_PARAMS = {
    "blur_sigma": {"type": "number", "required": False, "min": 0.0, "meta": {}},
    "max_range_px": {"type": "number", "required": False, "min": 0.000001, "meta": {}},
    "sensitivity": {"type": "number", "required": False, "min": 0.01, "meta": {}},
    "mask_factor": {"type": "string", "required": False, "empty": False,
                    "meta": {"references": "factors"}},
}

EDGE_FADE_PARAMS = {
    "label": {"type": "string", "required": False, "empty": False, "meta": {}},
    "ramp_width": {"type": "number", "required": False, "min": 0.1, "meta": {}},
    "sensitivity": {"type": "number", "required": False, "min": 0.01, "meta": {}},
}

SNOW_MASK_PARAMS = {
    # Two naming sets are accepted for rollback. The operation requires the
    # appropriate elevation, fade and slope thresholds and rejects mixed sets.
    "noise_id": {
        "type": "string", "required": False, "empty": False,
        "meta": {
            **NOISE_PROFILE_REFERENCE_META,
            "group": "Noise",
            "tooltip": "Noise pattern for local snowline displacement and transition variation.",
        },
    },
    "noise_scale": {
        "type": "number", "required": False,
        "min": 1e-06, 
        "meta": {
            "group": "Noise",
            "tooltip": "Spatial scale multiplier; changes feature size, not configured strength.",
        },
    },
    "line_elevation_m": {
        "type": "number", "required": False,
        "meta": {
            "group": "Snowline",
            "tooltip": "Baseline snowline in effective elevation meters. Higher values move snow uphill.",
        },
    },
    "line_jitter_m": {
        "type": "number", "required": False,
        "min": 0.0, 
        "meta": {
            "group": "Snowline",
            "tooltip": "Displacement in meters per unit of signed noise; not a maximum. Zero disables jitter.",
        },
    },
    "line_fade_m": {
        "type": "number", "required": False,
        "min": 0.0, 
        "meta": {
            "group": "Snowline",
            "tooltip": "Vertical interval above local snowline for initial snow appearance. Zero is a hard threshold.",
        },
    },
    "line_feather_px": {
        "type": "number", "required": False,
        "min": 0.0, 
        "meta": {
            "group": "Snowline",
            "tooltip": "Gaussian smoothing in output pixels, before transition variation. Zero disables it.",
        },
    },
    "transition_width_m": {
        "type": "number", "required": False,
        "min": 0.0, 
        "meta": {
            "group": "Transition",
            "tooltip": "Vertical extent above baseline over which coverage returns to one. Zero disables modulation.",
        },
    },
    "transition_coverage": {
        "type": "number", "required": False,
        "min": 0.0, "max": 1.0,
        "meta": {
            "group": "Transition",
            "tooltip": "Baseline opacity multiplier in the transition zone. Defaults to one.",
        },
    },
    "transition_variation": {
        "type": "number", "required": False,
        "min": 0.0, "max": 1.0,
        "meta": {
            "group": "Transition",
            "tooltip": "Signed noise multiplier for opacity. Zero removes texture, not baseline coverage reduction.",
        },
    },
    "slope_median_px": {
        "type": "integer", "required": False,
        "min": 0, 
        "meta": {
            "group": "Slope Retention",
            "tooltip": "Median slope filter window in pixels. Zero or one disables filtering.",
        },
    },
    "slope_blur_px": {
        "type": "number", "required": False,
        "min": 0.0, 
        "meta": {
            "group": "Slope Retention",
            "tooltip": "Gaussian slope smoothing after median filtering, in pixels. Zero disables it.",
        },
    },
    "slope_start_deg": {
        "type": "number", "required": False,
        "min": 0.0, "max": 90.0,
        "meta": {
            "group": "Slope Retention",
            "tooltip": "Angle where snow retention begins to decrease.",
        },
    },
    "slope_full_deg": {
        "type": "number", "required": False,
        "min": 0.0, "max": 90.0,
        "meta": {
            "group": "Slope Retention",
            "tooltip": "Angle where minimum retention is reached; must exceed slope_start_deg.",
        },
    },
    "slope_min_retention": {
        "type": "number", "required": False,
        "min": 0.0, "max": 1.0,
        "meta": {
            "group": "Slope Retention",
            "tooltip": "Fraction retained on steepest slopes. One disables slope reduction.",
        },
    },
    # Legacy rollback fields. They remain editable in legacy configurations.
    'snow_start_m': {'type': 'number', 'required': False, 'meta': {'group': 'Legacy Snow'}},
    'elevation_fade_m': {'type': 'number', 'required': False, 'min': 0.0, 'meta': {'group': 'Legacy Snow'}},
    'snowline_jitter_m': {'type': 'number', 'required': False, 'min': 0.0, 'meta': {'group': 'Legacy Snow'}},
    'edge_feather_px': {'type': 'number', 'required': False, 'min': 0.0, 'meta': {'group': 'Legacy Snow'}},
    'steep_start_deg': {'type': 'number', 'required': False, 'min': 0.0, 'meta': {'group': 'Legacy Snow'}},
    'steep_full_deg': {'type': 'number', 'required': False, 'min': 0.0, 'meta': {'group': 'Legacy Snow'}},
    'steep_min_retention': {'type': 'number', 'required': False, 'min': 0.0, 'max': 1.0, 'meta': {'group': 'Legacy Snow'}},
    'snow_noise_width_m': {'type': 'number', 'required': False, 'min': 0.0, 'meta': {'group': 'Legacy Snow'}},
    'snow_coverage': {'type': 'number', 'required': False, 'min': 0.0, 'max': 1.0, 'meta': {'group': 'Legacy Snow', 'tooltip': 'Baseline snow coverage within the interior modulation band. Omit to retain legacy coupled coverage and variation.'}},
    'snow_noise_strength': {'type': 'number', 'required': False, 'min': 0.0, 'max': 1.0, 'meta': {'group': 'Legacy Snow', 'tooltip': 'Spatial variation in interior snow coverage. With explicit snow_coverage, zero disables variation but retains baseline coverage.'}},
}


# raster_calculator's expression is compiled outside the factor op.  Its params
# block is intentionally empty here until that external contract is represented
# explicitly in this schema.
RASTER_CALCULATOR_PARAMS = {}

TERRAIN_SHADING_PARAMS = {
    "s1_strength": {
        "type": "number", "required": True, "min": 0.0, "max": 1.0,
        "meta": {"tooltip": "Detail shading contribution: 0 = off, 1 = full."},
    },
    "s2_strength": {
        "type": "number", "required": True, "min": 0.0, "max": 1.0,
        "meta": {"tooltip": "Broad shading contribution: 0 = off, 1 = full. Fractional values are supported."},
    },
    "shadow_strength": {
        "type": "number", "required": True, "min": 0.0, "max": 3.0,
        "meta": {"tooltip": (
            "Overall shadow intensity: 0 = off, 1 = baseline, above 1 = darker. "
            "Always respects min_brightness."
        )},
    },
    "blend_mode": {
        "type": "string", "required": True,
        "allowed": ["darken", "multiply"],
        "meta": {"tooltip": "Darken selects the darker source; multiply combines both attenuations."},
    },
    "min_brightness": {
        "type": "number", "required": True, "min": 0.0, "max": 1.0,
        "meta": {"tooltip": (
            "Minimum illumination multiplier after strength adjustment. "
            "Smooth fixed-range compression, not hard clipping."
        )},
    },
    "input_scale": {
        "type": "number", "required": False, "min": 0.000001,
        "meta": {"tooltip": "Input encoding divisor, normally 255 for byte hillshades."},
    },
}

# Cliff coverage shares the snow slope controls and their numeric constraints.
CLIFF_MASK_PARAMS = {
    **{
        key: {
            **SNOW_MASK_PARAMS[key],
            "meta": {**SNOW_MASK_PARAMS[key]["meta"], "group": "Slope"},
        }
        for key in ("slope_median_px", "slope_blur_px")
    },
    "slope_start_deg": {
        **SNOW_MASK_PARAMS["slope_start_deg"], "required": True,
        "meta": {"group": "Slope", "tooltip": "Angle where cliff coverage begins."},
    },
    "slope_full_deg": {
        **SNOW_MASK_PARAMS["slope_full_deg"], "required": True,
        "meta": {"group": "Slope", "tooltip": "Angle where maximum cliff coverage is reached; must exceed slope_start_deg."},
    },
    "slope_max_coverage": {
        "type": "number", "required": False, "min": 0.0, "max": 1.0,
        "meta": {"group": "Slope", "tooltip": "Maximum rock coverage on steep slopes. Defaults to one."},
    },
}

FACTOR_PARAM_SCHEMAS = {
    "mapped_signal": MAPPED_SIGNAL_PARAMS, "density": DENSITY_PARAMS, "raw_source": RAW_SOURCE_PARAMS,
    "theme_composite": THEME_COMPOSITE_PARAMS, "categorical_mask": CATEGORICAL_MASK_PARAMS,
    "constrained_signal": CONSTRAINED_SIGNAL_PARAMS, "protected_shaping": PROTECTED_SHAPING_PARAMS,
    "noise_overlay": NOISE_OVERLAY_PARAMS, "specular_highlights": SPECULAR_HIGHLIGHTS_PARAMS,
    "proximity_power": PROXIMITY_POWER_PARAMS, "edge_fade": EDGE_FADE_PARAMS,
    "snow_mask": SNOW_MASK_PARAMS, "cliff_mask": CLIFF_MASK_PARAMS, "raster_calculator": RASTER_CALCULATOR_PARAMS,
    "terrain_shading": TERRAIN_SHADING_PARAMS,
}

# Presentation schemas for operation-specific compositing settings.  The
# generic pipeline envelope remains unchanged for Cerberus validation; the
# schema-to-form-model layer selects these definitions using the sibling op.
# Keep operation-specific fields separate to avoid offering irrelevant controls.
COMPOSITING_PARAM_SCHEMAS = {
    "create_buffer": {
        "color": {
            "type": "list", "required": False,
            "minlength": 3, "maxlength": 3,
            "schema": {"type": "number", "min": 0, "max": 255},
            "meta": {},
        },
    },
    "adjust_tone": {
        "brightness": {
            "type": "number", "required": True,
            "meta": {},
        },
        "contrast": {
            "type": "number", "required": True, "min": 0,
            "meta": {},
        },
    },
    "gradient_fill": {
        "color_0": {
            "type": "list", "required": True,
            "minlength": 3, "maxlength": 3,
            "schema": {"type": "number", "min": 0, "max": 255},
            "meta": {},
        },
        "color_1": {
            "type": "list", "required": True,
            "minlength": 3, "maxlength": 3,
            "schema": {"type": "number", "min": 0, "max": 255},
            "meta": {},
        },
    },
}

# The specular_highlights implementation consumes spec.system_params rather
# than spec.params.  Keep those descriptions on the corresponding field; do
# not put them under ordinary params, where they would not reach the operation.
COMPOSITING_SYSTEM_PARAM_SCHEMAS = {
    "specular_highlights": {
        "color": {
            "type": "list", "required": True,
            "minlength": 3, "maxlength": 3,
            "schema": {"type": "number", "min": 0, "max": 255},
            "meta": {},
        },
        "intensity": {
            "type": "number", "required": False, "min": 0,
            "meta": {},
        },
    },
}

# Every allowed compositing op must be selectable, including those without
# documented dictionary parameters.
COMPOSITING_PARAM_SCHEMAS = {
    op: COMPOSITING_PARAM_SCHEMAS.get(op, {}) for op in BLEND_OPS
}
COMPOSITING_SYSTEM_PARAM_SCHEMAS = {
    op: COMPOSITING_SYSTEM_PARAM_SCHEMAS.get(op, {}) for op in BLEND_OPS
}

# Theme categories use refine_signal() plus their own appearance controls.
# Keep this separate from ordinary factor-op params: sharing implementation does
# not mean the two configuration contracts should accept the same fields.
THEME_FACTOR_PARAMS = {
    "enabled": {"type": "boolean", "required": True,
                "meta": {"priority": 0}},
    "blur_px": {"type": "number", "required": False, "min": 0.0,
                "meta": {}},
    "coverage_reduction": MASK_COVERAGE_REDUCTION,
    "noise_strength": MASK_NOISE_STRENGTH,
    "noise_id": {"type": "string", "required": False, "empty": False,
                 "meta": {**NOISE_PROFILE_REFERENCE_META,
                          }},
    "contrast": {
        "type": "number", "required": False, "min": 0.0, "max": 10.0,
        "meta": {},
    },
    "strength": {
        "type": "number", "required": False, "min": 0.0, "max": 1.0,
        "meta": {},
    },
    "smoothing_radius": {"type": "number", "required": False, "min": 0.0,
                         "meta": {}},
    "shift_noise_id": {"type": "string", "required": False, "nullable": True,
                       "meta": {**NOISE_PROFILE_REFERENCE_META,
                                }},
    "max_rgb_shift": {"type": "number", "required": False, "min": 0.0,
                      "meta": {}},
    "rgb_shift_vector": {
        "type": "list", "required": False, "minlength": 3, "maxlength": 3,
        "schema": {"type": "number", "min": -1.0, "max": 1.0},
        "meta": {},
    },
}

# The base lifecycle rules for all resources
LIFECYCLE_RULES = {
    "hidden": {"type": "boolean", "required": False,
               "meta": {"visible": False}},
    "enabled": {"type": "boolean", "required": False, "default": True,
                "meta": {"visible": False, "priority": 0} },
    "_deletion_id": {"type": "integer", "required": False,
                     "meta": {"visible": False}},
}

# Pipeline entries are explicitly user-toggleable. Other lifecycle fields
# remain valid YAML but are hidden in generated forms.
PIPELINE_LIFECYCLE_RULES = {
    **LIFECYCLE_RULES,
    "enabled": {**LIFECYCLE_RULES["enabled"], "meta": {"visible": True}},
    "_original_buffer": {"type": "string", "required": False,
                         "meta": {"visible": False}},
}

# Raster source references intentionally have no static ``meta.references``.
# Standalone configs declare ``sources``; manifest configs declare
# ``manifest.sources`` instead. GeoFramework's reference resolver currently
# requires a top-level target section, so ``references: sources`` would report
# false missing-target diagnostics in manifest mode. Resolve these through
# RenderConfig's source resolver, which already supports both modes.

RENDER_SCHEMA: dict[str, Any] = {
    "config_type": {"type": "string", "allowed": ["land_weaver"], "required": True},
    "version": {"type": "integer", "required": False, "default": 1},
    "seed": {"type": "integer", "required": False, "default": 1},
    "anchor": {"type": "string", "required": True},
    "debug_factors": {"type": "string", "allowed": ["true", "false"], "required": False},
    "refine_signal": {"type": "boolean", "required": False, "default": True},

    "files": {
        "type": "dict", "required": True, "valuesrules": {"type": "string"},
    },

    "theme_registry": {
        "type": "dict", "required": False,
        "schema": {
            "sources": {"type": "list", "required": True, "minlength": 1,
                        "schema": {"type": "string", "empty": False}},
        },
    },

    "theme_composite": {
        "type": "dict", "required": True, "schema": {
            "sources": {
                "type": "list", "required": True, "schema": {
                    "type": "string"  # Validates that every item in the list is a string
                },
            }
        },
    }, "sources": {
        # Standalone mode. Manifest mode omits this section altogether.
        "type": "dict", "required": False, "minlength": 1,
        "keysrules": {"type": "string", "empty": False},
        "valuesrules": {"type": "string", "empty": False},
    }, "manifest": {
        # A declarative source list, not the generated LiteBuild manifest itself.
        "type": "dict", "required": False, "nullable": False,
        "schema": {
            "step": {"type": "string", "required": False, "default": "LandWeaver",
                     "empty": False},
            "sources": {
                "type": "list", "required": True, "minlength": 1,
                "schema": {"type": "string", "empty": False},
            },
        },
        "meta": {"priority": 200}
    },

    "surfaces": {
        "type": "dict", "required": True, "valuesrules": {
            "type": "dict", "meta": {"help_context_field": "op"}, "schema": {
                "source": {"type": "string", "required": False, "meta": {"priority": 10}},
                "input_factor": {"type": "string", "required": False, "meta": {"priority": 10, "references": "factors"}},
                "color_ramp": {"type": "string", "required": False, "empty": False,
                               "meta": {"priority": 10, "references": "files"}},
                "op": {"type": "string", "required": True, "meta": {"priority": 0}},
                "desc": {"type": "string", "required": False, "meta": {"priority": 200}},
                "files": {"type": "list", "schema": {"type": "string"}, "required": False},
                "modifiers": {"type": "list", "schema": {"type": "string"}, "required": False,
                              "meta": {"references": "modifiers"}},
                **LIFECYCLE_RULES,
            }
        }
    },

    "modifiers": {
        "type": "dict", "required": False, "valuesrules": {
            "type": "dict", "meta": {"help_context_field": "op"}, "schema": {
                "op": {"type": "string", "required": True, "meta": {"priority": 0}},
                "max_rgb_shift": {"type": "float", "required": True, "meta": {}}, "rgb_shift_vector": {
                    "type": "list", "minlength": 3, "maxlength": 3, "schema": {"type": "float"},
                    "meta": {}
                }, "shift_noise_id": {"type": "string", "required": True,
                                    "meta": {**NOISE_PROFILE_REFERENCE_META}},
                "desc": {"type": "string", "required": False, "meta": {"priority": 200}}, **LIFECYCLE_RULES,
            }
        }
    },

    "factors": {
        "type": "dict", "required": False, "valuesrules": {
            "type": "dict", "meta": {"help_context_field": "op"}, "schema": {
                "op": {
                    "type": "string", "allowed": FACTOR_OPS, "required": True,
                    "meta": {"priority": 0}
                }, "sources": {
                    "type": "list", "schema": {"type": "string"}, "required": True
                }, "desc": {"type": "string", "required": False,
                    "meta": {"editor": "multiline", "rows": 3, "priority": 200,
                             "tooltip": "Explains the purpose of this factor."}}, "params": {
                    # Params are validated in a second pass using
                    # FACTOR_PARAM_SCHEMAS[op].  Keeping the envelope generic here
                    # avoids Cerberus oneof/anyof errors that obscure the actual
                    # invalid field from the user.
                    "type": "dict", "required": False,
                    "meta": {
                        "schema_selected_by": "op",
                        "schemas": FACTOR_PARAM_SCHEMAS,
                    },
                }, **LIFECYCLE_RULES,
            }
        }
    },

    "theme_factors": {
        "type": "dict", "required": True, "valuesrules": {
            "type": "dict", "schema": THEME_FACTOR_PARAMS,
        },
    },

    "noise_profiles": {
        "type": "dict", "required": False, "valuesrules": {
            "type": "dict", "schema": {
                "sigmas": {
                    "type": "list", "schema": {"type": "float"}, "required": True,
                    "meta": {},
                },
                "weights": {
                    "type": "list", "schema": {"type": "float"}, "required": True,
                    "meta": {},
                },
                "stretch": {
                    "type": "list", "minlength": 2, "maxlength": 2,
                    "schema": {"type": "float"},
                    "meta": {},
                },
                "seed_offset": {
                    "type": "integer", "required": False,
                    "meta": {},
                },
                "normalize": {
                    "type": "boolean", "required": False,
                    "meta": {"tooltip": (
                        "Standardize the complete noise field to zero mean and "
                        "standard deviation 0.10. Omit or disable for legacy amplitude."
                    )},
                },
                "desc": {"type": "string", "required": False, "meta": {"priority": 200}}, **LIFECYCLE_RULES,
            }
        }
    },

    "pipeline": {
        "type": "list", "required": True, "schema": {
            "type": "dict", "meta": {"help_context_field": "op"}, "schema": {
                "name": {"type": "string", "required": True, "meta": {"priority": 10}},
                "desc": {"type": "string", "required": False, "meta": {"priority": 200}},
                "op": {"type": "string", "allowed": BLEND_OPS, "required": True, "meta": {"priority": 0}},
                "factor": {"type": "string", "required": False, "meta": {"priority": 10,"references": "factors" }},
                "input_surfaces": {"type": "list", "schema": {"type": "string"},  "meta": {"references": "surfaces"},},
                "output_surface": {"type": "string", "required": False},
                "buffer": {"type": "string", "required": False},
                "merge_buffer": {"type": "string", "required": False},
                "scale": {"type": "float", "required": False},
                "bias": {"type": "float", "required": False},
                "contrast": {"type": "float", "required": False},
                "params": {
                    "type": "dict", "required": False,
                    "meta": {
                        "schema_selected_by": "op",
                        "schemas": COMPOSITING_PARAM_SCHEMAS,
                    },
                },
                "system_params": {
                    "type": "dict", "required": False,
                    "meta": {
                        "schema_selected_by": "op",
                        "schemas": COMPOSITING_SYSTEM_PARAM_SCHEMAS,
                    },
                }, **PIPELINE_LIFECYCLE_RULES,
            }
        }
    },

    "outputZZ": {
        "type": "dict", "required": False, "default": {}, "schema": {
            "creation_options": {
                "type": "dict", "required": False, "default": {}, "valuesrules": {
                    "anyof": [{"type": "string"}, {"type": "integer"}, {"type": "float"},
                              {"type": "boolean"}]
                },
            },
        },
    }, "ramps": {
        "type": "dict", "required": False, "valuesrules": {
            "type": "string", "empty": False,
        },

    },

    "blend_editor": {
        "type": "dict", "required": False, "schema": {
            "type": {
                "type": "string", "allowed": ["four_way_blend"], "required": True,
            },

            # A four-way blend is defined by exactly two independently controlled factors.
            # Axis names are user-defined and may be referenced by inspect.<name>.controls.
            "factors": {
                "type": "dict", "required": True, "minlength": 2, "maxlength": 2, "keysrules": {
                    "type": "string", "empty": False,
                }, "valuesrules": {
                    "type": "dict", "schema": {
                        "low": {
                            "type": "string", "required": True, "empty": False,
                        }, "high": {
                            "type": "string", "required": True, "empty": False,
                        },
                    },
                },
            },

            "palettes": {
                "type": "dict", "required": True, "minlength": 2, "maxlength": 2, "keysrules": {
                    "type": "string", "empty": False,
                }, "valuesrules": {
                    "type": "dict", "minlength": 2, "maxlength": 2, "keysrules": {
                        "type": "string", "empty": False,
                    }, "valuesrules": {
                        "type": "string", "empty": False,
                    },
                },
            },

            "region": {
                "type": "string", "required": False, "empty": False,
            },

            "inspect": {
                "type": "dict", "required": False, "keysrules": {
                    "type": "string", "empty": False,
                }, "valuesrules": {
                    "type": "dict", "schema": {
                        "source": {
                            "type": "string", "required": True, "empty": False,
                        }, "factor": {
                            "type": "string", "required": True, "empty": False,
                        }, "controls": {
                            "type": "string", "required": False, "empty": False,
                        },
                    },
                },
            },
        },
    },

}

# Schema sub-sections for the GUI
PIPELINE_ITEM_SCHEMA = RENDER_SCHEMA["pipeline"]["schema"]["schema"]
SURFACES_SCHEMA = RENDER_SCHEMA["surfaces"]["valuesrules"]["schema"]
FACTORS_SCHEMA = RENDER_SCHEMA["factors"]["valuesrules"]["schema"]
THEME_COMPOSITE_SCHEMA = RENDER_SCHEMA["theme_composite"]["schema"]
THEME_FACTORS_SCHEMA = RENDER_SCHEMA["theme_factors"]["valuesrules"]["schema"]
MODIFIERS_SCHEMA = RENDER_SCHEMA["modifiers"]["valuesrules"]["schema"]

# Simple Key-Value sections (Special handling)
# Since 'dem: path.tif' has no internal fields, we define a virtual one for the UI
SOURCES_SCHEMA = {"file_suffix": {"type": "string", "desc": "Raster Source Path"}}
FILES_SCHEMA = {"path": {"type": "string", "desc": "Support File Path"}}


class SectionName(StrEnum):
    NOISE_PROFILES = "noise_profiles"
    FILES = "files"
    SOURCES = "sources"
    MANIFEST = "manifest"
    SURFACES = "surfaces"
    MODIFIERS = "modifiers"
    FACTORS = "factors"
    PIPELINE = "pipeline"
    BLEND_EDITOR = "blend_editor"
    THEME_FACTORS = "theme_factors"
    OUTPUT = "output"
