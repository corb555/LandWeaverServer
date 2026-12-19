# LandWeaverServer Change Log

## 2026-12-16

<!-- deployment:a955f86bd734a2a72dcc9bc271af58c2f2f0c7c615b5edf5a7318a4e4557ed4f -->
### 18:40 — Disable render-time slope filtering and clarify tile timing

Remove snow/cliff slope median and blur configuration controls; retain internal filter helper with zero defaults. Reject 
obsolete parameters. Clarify aggregate wall-clock milliseconds per tile in the existing completion log.

3 modified files

- ` landweaverserver/contract/schema.py ` — Modified
- ` landweaverserver/render/factor_library.py ` — Modified
- ` landweaverserver/pipeline/pipeline_orchestrator.py ` — Modified


<!-- deployment:1d5ba593daff8ff130ba63a41f6eba02c0e48ffcfa521149f735b140b139064e -->
### 16:59 — Optional single-renderer cProfile profiling

Add --profile to profile only renderer zero around render_task calls, accumulating across jobs and writing one uniquely named pstat snapshot on worker exit. Exclude idle queue waits and preserve rendering, scheduling and shutdown policy.

4 modified files

- ` landweaverserver/pipeline/lw_server.py ` — Modified
- ` landweaverserver/pipeline/pipeline_service.py ` — Modified
- ` landweaverserver/pipeline/pipeline_runtime.py ` — Modified
- ` landweaverserver/pipeline/job_loops.py ` — Modified


<!-- deployment:9c9ec0e452e1ca9c13b8e5c339b1b42609a600ea22f1231d4ffb152106a35bcd -->
### 16:30 — Document server contracts and render engine architecture

Docstring-only enhancements to protocol, pipeline service, factor, surface, theme and compositing modules. No executable changes.

9 modified files

- ` landweaverserver/contract/protocol.py ` — Modified
- ` landweaverserver/pipeline/pipeline_service.py ` — Modified
- ` landweaverserver/render/compositing_engine.py ` — Modified
- ` landweaverserver/render/compositing_library.py ` — Modified
- ` landweaverserver/render/factor_engine.py ` — Modified
- ` landweaverserver/render/factor_library.py ` — Modified
- ` landweaverserver/render/surface_engine.py ` — Modified
- ` landweaverserver/render/surface_library.py ` — Modified
- ` landweaverserver/render/theme_engine.py ` — Modified


<!-- deployment:78722df43ead902dec508014a3ad53f037983b2ad69da62e88662b743d10af3f -->
### 15:50 — Document pipeline ownership and execution lifecycle

Docstring-only improvements to process startup, job orchestration, worker loops, tile rendering and server entry point. Document 
existing profiling behavior. No executable changes.

5 modified files

- ` landweaverserver/pipeline/pipeline_runtime.py ` — Modified
- ` landweaverserver/pipeline/pipeline_orchestrator.py ` — Modified
- ` landweaverserver/pipeline/job_loops.py ` — Modified
- ` landweaverserver/render/render_task.py ` — Modified
- ` landweaverserver/pipeline/lw_server.py ` — Modified


## 2026-12-15

<!-- deployment:eeb69c557947b54a759cf4010ae034ee4960bea2022c77535924493f8c00ad0f -->
### 19:04 — Color mottle — balanced and directional modes

Rename centered to balanced and one_sided to directional without changing the calculations or omitted-mode behavior.

4 modified files

- ` landweaverserver/contract/schema.py ` — Modified
- ` landweaverserver/common/keys.py ` — Modified
- ` landweaverserver/render/surface_library.py ` — Modified
- ` tests/test_color_mottle_shift_mode.py ` — Modified


<!-- deployment:9798722e0371cce282d92c6ccd60db69241d677c9024d40d0b46d6f37933e448 -->
### 16:22 — Color mottle — explicit shift modes

Add centered and one_sided surface mottle modes for signed production noise. Preserve omitted-mode rendering; pass the setting 
through the runtime modifier spec and schema. Add regression tests. Theme category mottle unchanged.

4 modified files · 1 added file

- ` landweaverserver/contract/schema.py ` — Modified
- ` landweaverserver/common/keys.py ` — Modified
- ` landweaverserver/render/render_config.py ` — Modified
- ` landweaverserver/render/surface_library.py ` — Modified
- ` tests/test_color_mottle_shift_mode.py ` — Added


<!-- deployment:113fe73108b5465ced2cc923431b1aa2c7b14a93402c759f169e98c5862e3c95 -->
### 12:06 — Resolve documentation and type annotation warnings

Add accurate parameter, return and yield annotations to the 13 affected modules; correct Google-style docstring indentation, 
duplicate and inaccurate return descriptions, and the factor-library module docstring. Preserve rendering algorithms, configuration 
rules, IPC behavior and existing tests.

13 modified files

- ` landweaverserver/common/ipc_packets.py ` — Modified
- ` landweaverserver/contract/protocol.py ` — Modified
- ` landweaverserver/pipeline/job_loops.py ` — Modified
- ` landweaverserver/render/color_ramp.py ` — Modified
- ` landweaverserver/render/color_ramp_hsv.py ` — Modified
- ` landweaverserver/render/compositing_library.py ` — Modified
- ` landweaverserver/render/factor_library.py ` — Modified
- ` landweaverserver/render/noise_engine.py ` — Modified
- ` landweaverserver/render/noise_library.py ` — Modified
- ` landweaverserver/render/pixel_trace.py ` — Modified
- ` landweaverserver/render/render_system.py ` — Modified
- ` landweaverserver/render/source_resolver.py ` — Modified
- ` landweaverserver/render/surface_library.py ` — Modified


<!-- deployment:c9d1294557ff2ad63c30fc3137a1294a01209d0ff05f6dd24aaa168a062e2954 -->
### 11:54 — Terrain shading — continuous shadow floor

Add optional shadow_floor for continuous illumination remapping after gamma. Preserve existing output with the neutral zero default, source strengths, blend modes, and protected_multiply. Add schema slider metadata, documentation and regression tests.

3 modified files · 1 added file

- ` landweaverserver/render/factor_library.py ` — Modified
- ` landweaverserver/contract/schema.py ` — Modified
- ` tests/test_terrain_shading.py ` — Modified
- ` tests/test_terrain_shadow_floor.py ` — Added


## 2026-12-13

<!-- deployment:feb724dfd181e5dfa59bdfb889555bd74aef8d06be6df34f32ce9edcd7bd1fce -->
### 23:54 — Terrain shading — gamma and protected multiplication

Separate full-range terrain illumination from surface-aware brightness protection. Replace shadow_strength and factor-level min_brightness with gamma; add 
protected_multiply with absolute luma floor and optional tint. Register schema and Pixel Trace support; retain existing multiply behavior and add regression 
coverage. Existing profiles require explicit updates.

5 modified files · 1 added file

- ` landweaverserver/render/factor_library.py ` — Modified
- ` landweaverserver/render/compositing_library.py ` — Modified
- ` landweaverserver/contract/schema.py ` — Modified
- ` landweaverserver/render/pixel_trace.py ` — Modified
- ` tests/test_terrain_shading.py ` — Modified
- ` tests/test_protected_multiply.py ` — Added


## 2026-12-12

<!-- deployment:ae99d6aa55d32109f5ea26c67097c606a3fb42471cbbb2b8307010a26a40abdc -->
### Terrain shading — remove fixed shadow exponent

Remove the fixed exponent of two from terrain_shading so shadow_strength is the sole intensity exponent and one preserves mixed illumination. Retain both blend 
modes, source strengths, NoData behavior and the hard minimum brightness cap. 


<!-- deployment:f9b80784c202a0399f295ff3f5afe7e5158cbf0578369abdeb16b74426391ef3 -->
### Terrain shading — hard minimum brightness

Replace minimum brightness tonal remapping with a strict lower bound on the terrain shading factor. Preserve existing shade mixing, source strengths, shadow 
intensity, blend modes and NoData handling. 


## 2026-12-11

<!-- deployment:8d466549366082866436a68bb161f85300cb78ace65b2ee67375d315ce7cfc87 -->
### Pixel Trace Phase 3

Effective conditioned factor and neutral-step suppression for Pixel Trace.


<!-- deployment:4a3dbcd79132bfd99e6344390fceddebd150a9eeaf58d70f69addf1aa4b2f7be -->
### Pixel Trace Phase 2 — server trace processing

Resolve geographic targets, capture one tile’s RGB neighborhoods, write the diagnostic directly from the render worker, and test compositing output equivalence.


<!-- deployment:c5bf76c2dd2c4eb0951b767f3c6ef5f77e7308f37686a011e9e2781e86e12de8 -->
### Pixel Trace phase 1

Add geographic trace target selection, preview request protocol and crosshair lifecycle. Trace renders remain ordinary previews; no diagnostic collection or JSON output.


## 2026-12-08

<!-- deployment:c24d364b4f334b0f0c11b478a9bc3a9dcf609392bd7622fb73685570cb86e72f -->
### Configure GeoTIFF output encoding

Require explicit lossless compression, predictor and BigTIFF policy in render.yml. Preserve RGB uint8 output, anchor geometry and 256-pixel storage blocks. 
Validate incompatible predictor settings without altering rendering caches or workers.


<!-- deployment:01a7bb816c1073ac578676c6e5fa7900771d64cf43f4290f9933e1dc3a8603bd -->
### Remove redundant compositing presentation schemas

Remove duplicated compositing parameter presentation tables and their references. Retain the operation selector metadata for catalog binding and preserve every 
server validation rule. Based on the pre-validation-change Step 6 schema.


## 2026-12-07

<!-- deployment:0b17d8fb0142c85b5acc7ceef6cdef491cbfde6489ac8ed2ac059df50892a74d -->
### Export operation parameter contracts (Step 3)

Publish explicitly registered parameter contracts in catalog.json, preserving parameter namespaces and validation metadata.


<!-- deployment:8222c2831bfc43ae3b226b3fb3cb8a17ca2f2185a7d7aae380b08c8c6ac61637 -->
### Define compositing operation parameter contracts (Step 2)

Declare all compositing dictionary parameters beside their registrations; preserve existing runtime behavior and separate system_params. Derive required 
parameter names from schema rules. Catalog export and central schema integration remain subsequent steps.


<!-- deployment:b24a6286671a84ca1bc19c26cfab435cef75ed8cda07cec4105d6b4f88ed5cfd -->
### Compositing parameter schema registration (step 1)

Add optional param_schema to operation metadata and registration; retain existing operation declarations and behavior.


<!-- deployment:75e775c100f4dc16e96f5113aa155bbccd66e6e3c674dbd24dd9aafc6f0ea667 -->
### Bounded numeric list sliders

Present bounded numeric list entries with existing sliders and optional positional labels. Preserve validation and YAML values.


## 2026-12-06

<!-- deployment:3d4e6a90df325df184741f1d652703991aa93dc640926bacb2906e740f749e35 -->
### Render slider legends

Add semantic min/mid/max labels to bounded numeric tuning controls without changing validation.


<!-- deployment:1e26697dc287dbaeaaa30508976c12e0626ff20d252b53f2eb9aae307064de50 -->
### Canonical Render parameter bounds

Use the same supported min/max for validation and slider controls; remove separate slider range metadata.


## 2026-12-05

<!-- deployment:36b06fc19aa785727e7effb4043fc9e78dc4160a1b7cdd9cf8c83ec61a8631d3 -->
### Complete Render manifest and theme composite help

Document the three remaining manifest and theme composite configuration fields without changing runtime behavior.


<!-- deployment:16d933d9a399ead09e424210926416e8d5db545ee4ce352848cc2822b75ea366 -->
### Align rendering configuration names and document shared specifications

Align modifier and operation names with YAML, update internal consumers, and document shared configuration fields in public specification classes.


## 2026-12-04

<!-- deployment:8e299880dd148079299053af043673c2c3904afb74ce05d5ea36c32b717862e9 -->
### Redesign canopy as continuous clustered opacity

Replace binary canopy coverage and two-stage refinement with a single density-calibrated continuous opacity ramp. Simplify the schema, noise dependencies, 
and regression tests. Preserve the expected vegetation density independently of cluster sharpness; leave render configurations and compositing unchanged.

- 2026-04-28 — 2.2.1 [STABILITY] Implemented simplified Schema V2. See schema v2.md for details.
- 
- 2026-04-25 — 2.2 [STABILITY] Cleaned up separation of Pipeline and RenderSystem. Added idle shutdown.
- 
- 2026-03-31 — 2.1 [PERF] Improved noise creation speed. Additional improvements through April 5.
- 
- Date unknown — 2.0 [STABILITY] Combined Factor and Logic config sections.
- 
- 2026-03-29 — 1.9 [STABILITY] Added detailed render config verification.
- 
- 2026-03-28 — 1.8 [FEAT] Added ability to add/delete pipeline steps without restarting pipeline.
- 
- 2026-03-28 — 1.7 [STABILITY] Refactored project into a Pipeline package, Render package and Common package.
- 
- 2026-03-27 — 1.6 [STABILITY] Better SHM partitioning and memory scaling. Fixed parameter passing.
- 
- 2026-03-25 — 1.5 [FEAT] Added high-fidelity theme smoothing and noise injection logic.
- 
- 2026-03-23 — 1.4 [STABILITY] Hardened error handling and socket recovery.
- 
- 2026-03-21 — 1.3 [PERF] Transitioned to client and daemon architecture to allow persisted state and tile caches.
- 
- 2026-03-11 — 1.2 [STABILITY] Internal refactoring and resource cleanup.
- 
- 2026-03-07 — 1.1 [PERF] Implemented multiprocessing.
- 
- 2026-03-06 — 1.0 [FEAT] Initial functional release.