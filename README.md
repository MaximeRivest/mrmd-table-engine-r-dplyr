# mrmd-table-engine-r-dplyr

Status: initial phase-1 implementation

R/dplyr engine plugin for MRMD linked tables.

This package is the first concrete engine implementation, but the platform must not assume R forever. This engine should therefore implement the generic runtime contract cleanly.

## What this package owns

- engine id: `r-dplyr`
- transform scaffolding for `.R` scripts
- compile operation intents to dplyr code
- preview generated code for UI/service consumers
- materialization contract for the R/dplyr backend

## What this package does not own

- metadata parsing
- generic runtime orchestration
- editor UI
- file picker / asset import
- table job protocol

## First public API

```js
createRDplyrEngine(options?)
```

Returned engine methods:

```js
id()
capabilities()
validateSpec(spec, sources)
scaffoldTransform(spec)
compileOps(spec, opList)
previewCode(spec, opList)
materialize(spec, context)
createSnapshot(spec, materializedResult, snapshotOptions)
```

## Docs

- Detailed contract: `spec.md`
- Progress tracker: `STATUS.md`

## Current phase

This engine now has an initial phase-1 implementation for:
- engine validation
- scaffold transform generation
- code generation for the first operation surface
- code preview generation
- subprocess materialization contract / `exec` delegation
- initial Tufte-aware snapshot generation from rows

It is still intentionally defined as a plugin so later engines can match the same runtime contract.
