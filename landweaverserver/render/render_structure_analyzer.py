"""Describe the active LandWeaver rendering structure without raster processing.

The report is an informational projection of a validated ``RenderConfig``.
It never audits the configuration, opens imagery, creates engines, or resolves
files. Unavailable definitions receive ``"missing"`` as their description.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import asdict, is_dataclass
from enum import Enum
import json
from pathlib import Path
from typing import Any

from landweaverserver.common.keys import DEFAULT_BUFFER

SCHEMA_VERSION = 1
REPORT_TYPE = "landweaver_render"
MISSING = "missing"
COMPOSITOR_PREFIX = "compositing_library.CompositingLibrary"
FACTOR_PREFIX = "factor_library.FactorLibrary"
SURFACE_MODULE = "surface_library"
NOISE_HELP_KEY = "noise_engine.NoiseEngine"
THEME_HELP_KEY = "theme_engine.ThemeEngine"

# The dataflow roles belong to the structural reporter, not rendering libraries.
SURFACE_OPERATIONS = frozenset({"blend_surfaces"})
CREATE_OPERATIONS = frozenset({"create_buffer"})
MERGE_OPERATIONS = frozenset({"blend_buffers"})
OUTPUT_OPERATIONS = frozenset({"output_buffer"})
SURFACE_HELP_NAMES = {"ramp": "ramp_operator", "theme": "theme_operator"}


def _json_value(value: Any) -> Any:
    """Convert metadata to JSON-native values without interpreting its meaning.

    Args:
        value: Configured scalar or nested runtime metadata.

    Returns:
        JSON-compatible copy of the value.
    """
    if is_dataclass(value) and not isinstance(value, type):
        return _json_value(asdict(value))
    if isinstance(value, Enum):
        return _json_value(value.value)
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, dict):
        return {str(k): _json_value(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [_json_value(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return sorted((_json_value(item) for item in value), key=str)
    if hasattr(value, "item") and callable(value.item):
        return _json_value(value.item())
    return value


def _desc(value: Any) -> str:
    """Represent an absent expected description with a neutral placeholder."""
    return str(value).strip() if value is not None and str(value).strip() else MISSING


def _ref(kind: str, name: str, role: str) -> dict[str, str]:
    """Create an already-resolved reference used in step input/output lists."""
    return {"kind": kind, "id": f"{kind}:{name}", "role": role}


def _registry_help_keys() -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    """Discover documented Python function names from existing registries.

    Returns:
        Mapping of registered compositor, factor and surface operations to
        catalog keys. No operation-library modifications are required.
    """
    from landweaverserver.render.compositing_library import COMPOSITING_REGISTRY
    from landweaverserver.render.factor_library import FACTOR_REGISTRY
    from landweaverserver.render.surface_library import (MODIFIER_REGISTRY,
                                                         SURFACE_PROVIDER_REGISTRY)

    compositors = {
        name: f"{COMPOSITOR_PREFIX}.{entry.func.__name__}"
        for name, entry in COMPOSITING_REGISTRY.items()
    }
    factors = {
        name: f"{FACTOR_PREFIX}.{func.__name__}"
        for name, func in FACTOR_REGISTRY.items()
    }
    surfaces = {
        name: f"{SURFACE_MODULE}.{func.__name__}"
        for name, func in SURFACE_PROVIDER_REGISTRY.items()
    }
    modifiers = {
        name: f"{SURFACE_MODULE}.{func.__name__}"
        for name, func in MODIFIER_REGISTRY.items()
    }
    return compositors, factors, {**surfaces, **modifiers}


class RenderStructureAnalyzer:
    """Create a presentation-ready, metadata-only structural summary.

    Args:
        render_config: Already constructed and validated ``RenderConfig``.

    The renderer's normal configuration validation is the sole authority on
    correctness. This class does not produce errors, warnings or diagnostics.
    """

    def __init__(self, render_config: Any) -> None:
        self.cfg = render_config
        self.data = render_config.data
        self.compositor_help, self.factor_help, self.surface_help = _registry_help_keys()
        self.factor_specs = {item.name: item for item in render_config.factors}
        self.surface_specs = {str(item.key): item for item in render_config.surfaces}
        self.buffers: OrderedDict[str, dict] = OrderedDict()
        self.current_states: dict[str, str] = {}
        self.steps: list[dict] = []
        self.states: list[dict] = []
        self.required_surfaces: set[str] = set()
        self.required_factors: set[str] = set()
        self.required_sources: set[str] = set()
        self.required_files: set[str] = set()
        self.required_modifiers: set[str] = set()
        self.required_noise: set[str] = set()
        self.generated_surfaces: dict[str, dict] = {}
        self.nodes: OrderedDict[str, dict] = OrderedDict()
        self.edges: list[dict] = []
        self._edge_keys: set[tuple[str, str, str]] = set()
        self.output: dict[str, Any] | None = None

    def _node(self, kind: str, name: str, *, label: str | None = None,
              group: str | None = "supporting_resources", sequence: int | None = None) -> str:
        """Register a graph node once, using stable section-qualified identity."""
        node_id = f"{kind}:{name}"
        if node_id not in self.nodes:
            self.nodes[node_id] = {"id": node_id, "kind": kind,
                                   "label": label or name, "group": group,
                                   "sequence": sequence, "ref_id": node_id}
        return node_id

    def _edge(self, start: str, end: str, role: str) -> None:
        """Connect graph nodes in the direction of dependency flow."""
        signature = (start, end, role)
        if signature not in self._edge_keys:
            self._edge_keys.add(signature)
            self.edges.append({"from": start, "to": end, "role": role, "label": None})

    def _resource(self, kind: str, name: Any, role: str, consumer: str) -> dict:
        """Attach a referenced supporting object to the consuming node."""
        name = str(name)
        resource_id = self._node(kind, name)
        self._edge(resource_id, consumer, role)
        if kind == "factor":
            self.required_factors.add(name)
        elif kind == "surface":
            self.required_surfaces.add(name)
        elif kind == "source":
            self.required_sources.add(name)
        elif kind == "file":
            self.required_files.add(name)
        return _ref(kind, name, role)

    def _buffer(self, name: str, step_id: str) -> dict:
        """Find or create a buffer group without checking render correctness."""
        if name not in self.buffers:
            self.buffers[name] = {"name": name, "is_default": name == DEFAULT_BUFFER,
                                  "step_ids": [], "initial_state_id": None,
                                  "final_state_id": None, "output_selected": False}
        self.buffers[name]["step_ids"].append(step_id)
        return self.buffers[name]

    def _read_state(self, buffer: str, role: str, step_id: str) -> dict:
        """Use the last recorded state or a neutral missing reference."""
        state_id = self.current_states.get(buffer)
        if state_id is None:
            # Preserve the graph and original buffer name, without auditing.
            state_id = self._node("buffer_state", f"{buffer}@missing",
                                  label=f"{buffer} ({MISSING})", group=buffer)
        self._edge(state_id, step_id, role)
        return {"kind": "buffer_state", "id": state_id, "role": role}

    def _write_state(self, buffer: str, step_id: str, reads: list[dict], *, create: bool) -> dict:
        """Record the state produced by one buffer-writing operation."""
        previous = None if create else self.current_states.get(buffer)
        state_id = self._node("buffer_state", f"{buffer}@{step_id}",
                              label=f"{buffer} after {step_id}", group=buffer)
        inputs = [ref["id"] for ref in reads if ref["kind"] == "buffer_state"]
        self.states.append({"id": state_id, "buffer": buffer,
                            "produced_by_step_id": step_id,
                            "previous_state_id": previous,
                            "input_state_ids": list(dict.fromkeys(inputs))})
        self._edge(step_id, state_id, "produces")
        self.current_states[buffer] = state_id
        entry = self.buffers[buffer]
        if entry["initial_state_id"] is None:
            entry["initial_state_id"] = state_id
        entry["final_state_id"] = state_id
        return {"kind": "buffer_state", "id": state_id, "role": "produced_buffer"}

    def _pipeline(self) -> None:
        """Walk enabled compositor instructions only through the selected output."""
        for runtime_index, spec in enumerate(self.cfg.pipeline):
            if not spec.enabled:
                continue
            sequence = len(self.steps) + 1
            step_id = f"step:{sequence}"
            op = str(spec.op)
            kind = ("surface_create" if op in SURFACE_OPERATIONS else
                    "buffer_create" if op in CREATE_OPERATIONS else
                    "buffer_merge" if op in MERGE_OPERATIONS else
                    "buffer_output" if op in OUTPUT_OPERATIONS else "buffer_update")
            target = None if kind == "surface_create" else str(spec.buffer or DEFAULT_BUFFER)
            name = str(getattr(spec, "name", "") or op)
            source_index = getattr(spec, "source_index", runtime_index)
            source_index = runtime_index if source_index is None or source_index < 0 else source_index
            self._node("step", str(sequence), label=name,
                       group=target or "supporting_resources", sequence=sequence)
            reads: list[dict] = []
            writes: list[dict] = []
            if target is not None:
                self._buffer(target, step_id)
                if kind not in ("buffer_create",):
                    reads.append(self._read_state(target, "selected_buffer" if kind == "buffer_output"
                                                  else "previous_buffer", step_id))
                if kind == "buffer_merge" and spec.merge_buffer:
                    reads.append(self._read_state(str(spec.merge_buffer), "merge_buffer", step_id))
                    self._buffer(str(spec.merge_buffer), step_id)
            # Solid color creation intentionally doesn't use the optional surface.
            uses_surface = not (kind == "buffer_create" and spec.params.get("color") is not None)
            if uses_surface:
                for surface in spec.input_surfaces or ():
                    reads.append(self._resource("surface", surface, "input_surface", step_id))
            if spec.factor:
                reads.append(self._resource("factor", spec.factor, "blend_factor", step_id))
            if spec.mask_nm:
                reads.append(self._resource("factor", spec.mask_nm, "region_mask", step_id))
            if kind == "surface_create":
                surface_name = str(spec.output_surface or MISSING)
                surface_id = self._node("surface", surface_name)
                self._edge(step_id, surface_id, "produces")
                writes.append(_ref("surface", surface_name, "produced_surface"))
                self.generated_surfaces[surface_name] = {
                    "producer": step_id, "input_surfaces": list(spec.input_surfaces or ()),
                    "factor": spec.factor, "params": dict(spec.params or {}),
                    "description": _desc(spec.desc), "operation": op,
                }
            elif kind == "buffer_output":
                self._node("output", "final", label="Final output", group=target)
                self._edge(step_id, "output:final", "final_output")
                writes.append(_ref("output", "final", "final_output"))
                self.buffers[target]["output_selected"] = True
                self.output = {"step_id": step_id, "buffer": target,
                               "state_id": self.current_states.get(target) or
                               f"buffer_state:{target}@missing"}
            else:
                writes.append(self._write_state(target, step_id, reads,
                                                create=(kind == "buffer_create")))
            step = {"id": step_id, "sequence": sequence, "source_index": source_index,
                    "name": name, "operation": op, "kind": kind,
                    "description": _desc(spec.desc),
                    "documentation_key": self.compositor_help.get(op),
                    "target_buffer": target, "reads": reads, "writes": writes,
                    "parameters": {"scale": spec.scale, "bias": spec.bias,
                                   "contrast": spec.contrast, "params": dict(spec.params or {}),
                                   **({"system_params": dict(getattr(spec, "system_params"))}
                                      if getattr(spec, "system_params", None) is not None else {})},
                    "parameter_help_keys": self._parameter_help(self.compositor_help.get(op),
                                                                 spec.params or {})}
            self.steps.append(step)
            if kind == "buffer_output":
                break

    @staticmethod
    def _parameter_help(help_key: str | None, params: dict) -> dict[str, str]:
        """Identify documentation for explicit parameters without parsing defaults."""
        return {key: f"{help_key}.Configuration.{key}" for key in sorted(params)} if help_key else {}

    def _expand_resources(self) -> None:
        """Follow referenced support branches, leaving unrelated definitions out."""
        seen_surfaces: set[str] = set()
        seen_factors: set[str] = set()
        while True:
            pending_surfaces = sorted(self.required_surfaces - seen_surfaces)
            pending_factors = sorted(self.required_factors - seen_factors)
            if not pending_surfaces and not pending_factors:
                break
            for name in pending_surfaces:
                seen_surfaces.add(name)
                ident = self._node("surface", name)
                spec = self.surface_specs.get(name)
                if spec is None:
                    generated = self.generated_surfaces.get(name)
                    if generated:
                        for parent in generated["input_surfaces"]:
                            self._resource("surface", parent, "input_surface", ident)
                        if generated["factor"]:
                            self._resource("factor", generated["factor"], "blend_factor", ident)
                    continue
                if spec.source:
                    self._resource("source", spec.source, "source_input", ident)
                if spec.input_factor:
                    self._resource("factor", spec.input_factor, "input_factor", ident)
                for factor in spec.required_factors or ():
                    self._resource("factor", factor, "required_factor", ident)
                if spec.color_ramp:
                    self._resource("file", spec.color_ramp, "color_ramp", ident)
                for file_name in spec.files or ():
                    self._resource("file", file_name, "supporting_file", ident)
                for modifier_name in spec.modifiers or ():
                    self.required_modifiers.add(str(modifier_name))
                    modifier_id = self._node("modifier", str(modifier_name),
                                             label=f"Modifier: {modifier_name}")
                    self._edge(modifier_id, ident, "modifier_input")
            for name in pending_factors:
                seen_factors.add(name)
                ident = self._node("factor", name)
                spec = self.factor_specs.get(name)
                if spec is None:
                    continue
                for source in spec.sources or ():
                    self._resource("source", source, "source_input", ident)
                for factor in spec.required_factors or ():
                    self._resource("factor", factor, "required_factor", ident)
                mask = (spec.params or {}).get("mask_factor")
                if mask:
                    self._resource("factor", mask, "mask_factor", ident)
                for file_name in spec.files or ():
                    self._resource("file", file_name, "supporting_file", ident)
                noise = (spec.params or {}).get("noise_id") or spec.noise_id
                if noise and noise != "none":
                    self.required_noise.add(str(noise))
                    self._edge(self._node("noise", str(noise),
                                          label=f"Noise: {noise}"), ident, "noise_input")
        for name in sorted(self.required_modifiers):
            modifier = self.cfg.modifiers.get(name)
            if modifier is not None and modifier.noise_id and modifier.noise_id != "none":
                self.required_noise.add(str(modifier.noise_id))
                self._edge(self._node("noise", str(modifier.noise_id),
                                      label=f"Noise: {modifier.noise_id}"),
                           f"modifier:{name}", "noise_input")

    def _theme(self) -> dict:
        """Describe theme metadata only when a theme factor/surface participates."""
        used = "theme_composite" in self.required_factors or any(
            self.surface_specs.get(name) is not None and
            self.surface_specs[name].op == "theme" for name in self.required_surfaces)
        if not used:
            return {"used": False, "composite_factor_id": None, "source_ids": [],
                    "category_factors": [], "smoothing": None,
                    "render_settings": None, "files": []}
        source_names = list((self.cfg.theme_composite or {}).get("sources", []))
        for source in source_names:
            self.required_sources.add(str(source))
            self._node("source", str(source))
        category_factors = []
        for name, category in sorted((self.cfg.theme_factors or {}).items()):
            if not category.get("enabled", True):
                continue
            noise_ids = []
            for key in ("noise_id", "shift_noise_id"):
                noise = category.get(key)
                if noise and noise != "none":
                    noise_ids.append(f"noise:{noise}")
                    self.required_noise.add(str(noise))
                    noise_node = self._node("noise", str(noise))
                    if "theme_composite" in self.required_factors:
                        self._edge(noise_node, "factor:theme_composite", "theme_noise")
                    for surface_name in sorted(self.required_surfaces):
                        spec = self.surface_specs.get(surface_name)
                        if spec is not None and spec.op == "theme":
                            self._edge(noise_node, f"surface:{surface_name}", "theme_noise")
            category_factors.append({"name": name, "enabled": True,
                                     "parameters": {k: v for k, v in category.items()
                                                    if k not in ("hidden", "desc")},
                                     "noise_profile_ids": list(dict.fromkeys(noise_ids)),
                                     "description": _desc(category.get("desc")),
                                     "documentation_key": THEME_HELP_KEY})
        theme_files = ["file:theme_qml"] if "theme_qml" in self.data.get("files", {}) else []
        if theme_files:
            self.required_files.add("theme_qml")
            self._node("file", "theme_qml")
        return {"used": True,
                "composite_factor_id": "factor:theme_composite" if
                "theme_composite" in self.required_factors else None,
                "source_ids": [f"source:{name}" for name in source_names],
                "category_factors": category_factors,
                "smoothing": self.cfg.theme_smoothing_specs or None,
                "render_settings": self.cfg.theme_render or None,
                "files": theme_files}

    def _supporting_collections(self) -> tuple[list, list, list, list, list, list]:
        """Materialize normalized definitions for resources referenced by the graph."""
        surfaces = []
        for name in sorted(self.required_surfaces):
            spec = self.surface_specs.get(name)
            derived = self.generated_surfaces.get(name)
            source = str(spec.source) if spec and spec.source else None
            factor = str(spec.input_factor) if spec and spec.input_factor else None
            ramp = str(spec.color_ramp) if spec and spec.color_ramp else None
            modifiers = list(spec.modifiers or []) if spec else []
            files = list(spec.files or []) if spec else []
            surfaces.append({"id": f"surface:{name}", "name": name,
                             "operation": spec.op if spec else (derived or {}).get("operation", MISSING),
                             "description": _desc(spec.desc if spec else (derived or {}).get("description")),
                             "documentation_key": self.surface_help.get(spec.op) if spec else
                             self.compositor_help.get((derived or {}).get("operation")),
                             "producer_step_id": derived["producer"] if derived else None,
                             "source_id": f"source:{source}" if source else None,
                             "input_factor_id": f"factor:{factor}" if factor else None,
                             "required_factor_ids": [f"factor:{x}" for x in
                                                     (spec.required_factors or ())] if spec else
                                                     ([f"factor:{derived['factor']}"] if derived and
                                                      derived.get("factor") else []),
                             "color_ramp_file_id": f"file:{ramp}" if ramp else None,
                             "modifier_ids": [f"modifier:{m}" for m in modifiers],
                             "file_ids": [f"file:{f}" for f in files],
                             "parameters": {"source": source, "input_factor": factor,
                                            "color_ramp": ramp} if spec else
                                            (derived or {}).get("params", {}),
                             "input_surface_ids": [f"surface:{s}" for s in
                                                   (derived or {}).get("input_surfaces", [])]})
        factors = []
        for name in sorted(self.required_factors):
            spec = self.factor_specs.get(name)
            parameters = dict(spec.params or {}) if spec else {}
            required = list(spec.required_factors or ()) if spec else []
            if parameters.get("mask_factor"):
                required.append(parameters["mask_factor"])
            noises = []
            if spec:
                noise = parameters.get("noise_id") or spec.noise_id
                if noise and noise != "none":
                    noises.append(str(noise))
            key = self.factor_help.get(spec.op) if spec else None
            factors.append({"id": f"factor:{name}", "name": name,
                            "operation": spec.op if spec else MISSING,
                            "description": _desc(spec.desc if spec else None),
                            "documentation_key": key,
                            "source_ids": [f"source:{s}" for s in (spec.sources or ())] if spec else [],
                            "required_factor_ids": [f"factor:{f}" for f in dict.fromkeys(required)],
                            "file_ids": [f"file:{f}" for f in (spec.files or ())] if spec else [],
                            "noise_profile_ids": [f"noise:{n}" for n in noises],
                            "parameters": parameters, "categories": dict(spec.categories or {}) if spec else {},
                            "parameter_help_keys": self._parameter_help(key, parameters)})
        modifiers = []
        for name in sorted(self.required_modifiers):
            spec = self.cfg.modifiers.get(name)
            modifiers.append({"id": f"modifier:{name}", "name": name,
                              "operation": spec.op if spec else MISSING,
                              "description": _desc(spec.desc if spec else None),
                              "documentation_key": self.surface_help.get(spec.op) if spec else None,
                              "noise_profile_id": f"noise:{spec.noise_id}" if spec and spec.noise_id else None,
                              "parameters": {"max_rgb_shift": spec.max_rgb_shift,
                                             "rgb_shift_vector": spec.rgb_shift_vector,
                                             "shift_noise_id": spec.noise_id} if spec else {}})
        noises = []
        for name in sorted(self.required_noise):
            spec = self.cfg.noises.get(name)
            noises.append({"id": f"noise:{name}", "name": name,
                           "description": _desc(spec.desc if spec else None),
                           "documentation_key": NOISE_HELP_KEY if spec else None,
                           "parameters": {"sigmas": spec.sigmas, "weights": spec.weights,
                                          "stretch": spec.stretch,
                                          "seed_offset": spec.seed_offset} if spec else {}})
        source_mode = "manifest" if self.cfg.uses_manifest else "standalone"
        source_map = ({name: name for name in self.cfg.manifest_sources}
                      if self.cfg.uses_manifest else self.data.get("sources", {}))
        sources = []
        for name in sorted(self.required_sources):
            spec = self.cfg.source_specs.get(name)
            sources.append({"id": f"source:{name}", "name": name, "source_mode": source_mode,
                            "producer_step": None,
                            "configured_reference": source_map.get(name),
                            "resolved_path": None, "resolution_status": "not_requested",
                            "spec": {"dtype": str(spec.dtype), "halo_px": spec.halo_px} if spec else {},
                            "description": None})
        files = []
        for name in sorted(self.required_files):
            reference = self.data.get("files", {}).get(name)
            purpose = ("theme_qml" if name == "theme_qml" else
                       "color_ramp" if any(spec.color_ramp == name for spec in self.surface_specs.values())
                       else "supporting")
            files.append({"id": f"file:{name}", "name": name, "purpose": purpose,
                          "configured_reference": str(reference) if reference is not None else MISSING,
                          "resolved_path": None, "documentation_key": None})
        return surfaces, factors, modifiers, noises, sources, files

    def generate(self) -> dict[str, Any]:
        """Return the complete structural model using only configuration metadata.

        Returns:
            Versioned dictionary compatible with Render Structural Report v1.
        """
        self._pipeline()
        self._expand_resources()
        theme = self._theme()
        surfaces, factors, modifiers, noise, sources, files = self._supporting_collections()
        selected = self.output or {"step_id": MISSING, "buffer": MISSING,
                                   "state_id": f"buffer_state:{MISSING}@missing"}
        report = {"schema_version": SCHEMA_VERSION, "report_type": REPORT_TYPE,
                  "metadata": {"config_file": Path(self.cfg.config_path).name,
                               "default_buffer": DEFAULT_BUFFER,
                               "selected_output": selected,
                               "execution_rule": "through_first_enabled_output_buffer",
                               "source_mode": "manifest" if self.cfg.uses_manifest else "standalone",
                               "source_resolution": "logical_only", "config_fingerprint": None,
                               "region": None,
                               "manifest_step": self.cfg.manifest_step if self.cfg.uses_manifest else None,
                               "config_id": None},
                  "summary": {"executed_steps": len(self.steps), "buffer_count": len(self.buffers),
                              "surface_count": len(surfaces), "factor_count": len(factors),
                              "source_count": len(sources), "output_buffer": selected["buffer"],
                              "output_step_id": selected["step_id"]},
                  "buffers": list(self.buffers.values()), "steps": self.steps,
                  "buffer_states": self.states,
                  "graph": {"nodes": list(self.nodes.values()), "edges": self.edges},
                  "surfaces": surfaces, "factors": factors,
                  "modifiers": modifiers, "noise_profiles": noise,
                  "theme": theme, "sources": sources, "files": files}
        result = _json_value(report)
        # Fail only for a serialization programming error, not a config audit.
        json.dumps(result, allow_nan=False)
        return result


def generate_render_structure(render_config: Any) -> dict[str, Any]:
    """Build a JSON-compatible render structural summary.

    Args:
        render_config: Validated and normalized server ``RenderConfig``.

    Returns:
        Structural report dictionary, requiring no raster job resources.
    """
    return RenderStructureAnalyzer(render_config).generate()
