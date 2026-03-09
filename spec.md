# mrmd-table-engine-r-dplyr — Spec

## Engine id

```text
r-dplyr
```

## Purpose

Compile engine-neutral table operation intents into R/dplyr transforms and materialize the result.

## Factory

### `createRDplyrEngine(options?)`

Returns an engine plugin compatible with `mrmd-table-runtime`.

## Engine interface

```js
engine.id()
engine.capabilities()
engine.validateSpec(spec, sources)
engine.scaffoldTransform(spec)
engine.compileOps(spec, opList)
engine.previewCode(spec, opList)
engine.materialize(spec, context)
engine.createSnapshot(spec, materializedResult, snapshotOptions)
```

## Initial capabilities

```js
{
  sort: true,
  filter: true,
  formulaColumns: true,
  groupBy: true,
  summarize: true,
  windowFunctions: true,
  rollingWindows: true,
  joins: true,
  bindRows: true,
  bindCols: true,
  rawSourceEdit: false,
  advancedRowPatch: true,
  tufteSnapshotPreservation: true,
  tufteSnapshotGeneration: true,
  codePreview: true,
  schemaInspection: true,
  streamingMaterialization: false,
  provenanceMapping: false,
  incrementalCheckpointing: false,
}
```

Notes:
- `advancedRowPatch: true` only means the engine can generate code for it when an explicit key exists.
- `rawSourceEdit: false` means source editing is not an engine-owned transform feature; raw-source edits should happen through source/host workflows.

## Scaffold template

Initial scaffold shape:

```r
library(readr)
library(dplyr)
library(arrow)

sales_tbl <- mrmd_read_source("sales")

view_tbl <- sales_tbl |>
  # --- MRMD OPS START ---
  identity()
  # --- MRMD OPS END ---

mrmd_write_table(view_tbl, "../_assets/tables/sales-summary/cache.arrow")
```

The exact helper names may evolve, but phase 1 should keep these principles:
- sources are referred to by metadata name
- MRMD owns a clear managed ops block
- the final output object is stable (`view_tbl` by default)

## Initial op mappings

### `sort`

Input:

```js
{ type: 'sort', column: 'Revenue', direction: 'desc' }
```

Output:

```r
arrange(desc(Revenue))
```

### `filter`

Input:

```js
{ type: 'filter', expression: 'region != "Internal"' }
```

Output:

```r
filter(region != "Internal")
```

### `formulaColumn`

Input:

```js
{ type: 'formulaColumn', name: 'margin', expression: 'revenue / cost' }
```

Output:

```r
mutate(margin = revenue / cost)
```

### `groupBy`

Input:

```js
{ type: 'groupBy', columns: ['region'] }
```

Output:

```r
group_by(region)
```

### `summarize`

Input:

```js
{
  type: 'summarize',
  groups: ['region'],
  measures: [
    { name: 'revenue', expression: 'sum(revenue, na.rm = TRUE)' },
    { name: 'avg_margin', expression: 'mean(margin, na.rm = TRUE)' }
  ],
  groupsMode: 'drop'
}
```

Output:

```r
group_by(region) |>
  summarise(
    revenue = sum(revenue, na.rm = TRUE),
    avg_margin = mean(margin, na.rm = TRUE),
    .groups = "drop"
  )
```

### `windowFunction`

Input:

```js
{
  type: 'windowFunction',
  partitionBy: ['region'],
  orderBy: [{ column: 'revenue', direction: 'desc' }],
  function: 'min_rank',
  output: 'rank'
}
```

Output:

```r
group_by(region) |>
  mutate(rank = min_rank(desc(revenue)))
```

### `rollingWindow`

Input:

```js
{
  type: 'rollingWindow',
  orderBy: [{ column: 'date', direction: 'asc' }],
  frame: { before: 6, after: 0 },
  function: 'mean',
  input: 'revenue',
  output: 'avg_7'
}
```

One acceptable output strategy is:

```r
arrange(date) |>
  mutate(avg_7 = slider::slide_dbl(revenue, mean, .before = 6, .complete = TRUE))
```

This means rolling operations may require engine-specific helper packages such as `slider`.

### `join`

Input:

```js
{
  type: 'join',
  source: 'customers',
  joinType: 'left',
  by: [{ left: 'customer_id', right: 'id' }]
}
```

Output:

```r
left_join(customers_tbl, by = c("customer_id" = "id"))
```

### `bindRows`

Input:

```js
{ type: 'bindRows', source: 'part_b' }
```

Output:

```r
bind_rows(part_b_tbl)
```

### `bindCols`

Input:

```js
{ type: 'bindCols', source: 'derived_tbl' }
```

Output:

```r
bind_cols(derived_tbl)
```

### `advancedPatch`

Only valid when a declared key exists.

Input:

```js
{
  type: 'advancedPatch',
  key: { order_id: 1001 },
  changes: { revenue: 999 }
}
```

One acceptable output strategy is a keyed `rows_update(...)` helper pattern.

## Code preview

`previewCode(spec, opList)` should return readable code suitable for:
- workspace side panel preview
- backend/service diagnostics
- user confirmation in advanced flows

Suggested result shape:

```js
{
  language: 'r',
  code: 'view_tbl <- view_tbl |> arrange(desc(Revenue))',
}
```

## Materialization contract

Phase 1 recommended execution style:
- subprocess adapter using `Rscript`
- runtime supplies paths, env, cwd, and execution helpers via context

Suggested `context` fields:
- `projectRoot`
- `cwd`
- `env`
- `exec`
- `logger`

Current phase-1 implementation supports two modes:

### 1. Contract mode (no `exec` provided)

The engine returns a subprocess contract describing how materialization should run.
This is useful for backend hosts that want to execute the contract themselves.

### 2. Delegated execution mode (`exec` provided)

If `context.exec(contract)` is provided, the engine delegates execution and expects the host to return a materialization result object.

Suggested materialization result:

```js
{
  engineId: 'r-dplyr',
  cachePath: '../_assets/tables/sales-summary/cache.arrow',
  rowCount: 123,
  columnNames: ['Region', 'Revenue', 'Margin'],
  schema: [ ... ],
  diagnostics: [],
}
```

## Snapshot generation

`createSnapshot(spec, materializedResult, snapshotOptions)` should create canonical markdown table text for the published snapshot.

It must be designed to preserve and eventually generate MRMD's Tufte-style markdown table features, including:
- width hints in delimiter rows
- decimal alignment markers
- caption conventions
- spanning structure where the snapshot layout calls for it

Current phase-1 implementation supports:
- passthrough when `materializedResult.markdown` already exists
- markdown generation from `rows` + `columnNames` / `columns`
- optional Tufte metadata such as captions, widths, alignments, and decimal columns

Phase 1 can assume:
- snapshot rows are read from the materialized result/cache
- document-view truncation rules come from `spec.view.document.maxRows`
- Tufte-aware preservation is required even before full analytical-layout generation is complete

## MVP scope

Phase-1 implementation must support:
- single-source CSV linked table
- scaffold transform generation
- one op end to end: `sort`
- code preview for sort
- materialization contract for R subprocess execution
- markdown snapshot creation from materialized result
- Tufte-aware snapshot preservation for basic existing table semantics

Out of scope for phase 1:
- joins end to end
- raw source editing
- provenance mapping from result rows back to source rows
- checkpointed incremental caches
- group/summarize/window/rolling execution end to end
