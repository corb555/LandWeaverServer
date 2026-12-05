# LandWeaverServer Change Log

## 2026-12-05

<!-- deployment:16d933d9a399ead09e424210926416e8d5db545ee4ce352848cc2822b75ea366 -->
### Align rendering configuration names and document shared specifications

Align modifier and operation names with YAML, update internal consumers, and document shared configuration fields in public specification classes.


## 2026-12-04

<!-- deployment:8e299880dd148079299053af043673c2c3904afb74ce05d5ea36c32b717862e9 -->
### Redesign canopy as continuous clustered opacity

Replace binary canopy coverage and two-stage refinement with a single density-calibrated continuous opacity ramp. Simplify the schema, noise dependencies, and regression tests. Preserve the expected vegetation density independently of cluster sharpness; leave render configurations and compositing unchanged.

