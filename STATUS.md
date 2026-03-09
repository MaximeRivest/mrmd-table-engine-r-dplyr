# mrmd-table-engine-r-dplyr — Status

## Vision

Provide the first full engine implementation for linked tables using R/dplyr, while proving the generic engine contract is sound.

## Current phase

Initial phase-1 engine implementation complete.

## Done

- package created
- README created
- spec draft created
- status tracker created
- implemented engine factory
- implemented capability surface
- implemented spec validation for the first engine constraints
- implemented scaffold transform generation
- implemented code generation for sort/filter/formula/group/summarize/window/rolling/join/bind/advanced patch ops
- implemented code preview generation
- implemented subprocess materialization contract / `exec` delegation
- implemented initial Tufte-aware snapshot generation from rows/metadata
- added node tests for the phase-1 engine surface

## Next

- tighten actual subprocess execution expectations for real R integration
- decide where helper functions like `mrmd_read_source()` and `mrmd_write_table()` should ultimately live
- align runtime integration to this concrete result shape
- build the first end-to-end path that uses the real engine instead of test doubles

## Later

- richer diagnostics from real R execution
- source-kind support beyond local files
- provenance-aware source correction helpers
- more advanced Tufte analytical snapshot layouts with spanning/grouped headers

## Risks / open questions

- how much R helper code should be generated vs shipped as helper library?
- how should engine runtime dependencies (`Rscript`, packages) be validated and reported?
