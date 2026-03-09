import test from 'node:test';
import assert from 'node:assert/strict';

import { createRDplyrEngine } from '../src/index.js';

function createSpec(overrides = {}) {
  return {
    id: 'sales-summary',
    engine: 'r-dplyr',
    sources: [
      {
        name: 'sales',
        role: 'primary',
        kind: 'file',
        path: '../_assets/tables/sales-summary/source.csv',
        format: 'csv',
        editable: true,
      },
      {
        name: 'customers',
        role: 'lookup',
        kind: 'file',
        path: '../_assets/tables/sales-summary/customers.csv',
        format: 'csv',
        editable: false,
      },
    ],
    transform: {
      path: '../_assets/tables/sales-summary/transform.R',
      output: 'view_tbl',
      managedBlock: 'mrmd-ops-v1',
    },
    cache: {
      path: '../_assets/tables/sales-summary/cache.arrow',
      format: 'arrow',
    },
    key: {
      columns: ['order_id'],
    },
    ...overrides,
  };
}

test('engine id and capabilities are exposed', () => {
  const engine = createRDplyrEngine();
  assert.equal(engine.id(), 'r-dplyr');
  assert.equal(engine.capabilities().sort, true);
  assert.equal(engine.capabilities().groupBy, true);
  assert.equal(engine.capabilities().tufteSnapshotGeneration, true);
});

test('validateSpec reports obvious engine/source issues', async () => {
  const engine = createRDplyrEngine();

  const wrongEngine = await engine.validateSpec(
    createSpec({ engine: 'python-polars' }),
    [{ source: { name: 'sales' } }]
  );
  assert.ok(wrongEngine.diagnostics.some(d => d.code === 'wrong-engine'));

  const unsupportedSource = await engine.validateSpec(
    createSpec({
      sources: [
        {
          name: 'sales',
          role: 'primary',
          kind: 'database',
          object: 'warehouse.sales',
          format: 'duckdb',
        },
      ],
    }),
    [{ source: { name: 'sales' } }]
  );
  assert.ok(unsupportedSource.diagnostics.some(d => d.code === 'unsupported-source-kind'));
});

test('scaffoldTransform builds a full R script with helper bindings', async () => {
  const engine = createRDplyrEngine();
  const result = await engine.scaffoldTransform(createSpec());

  assert.ok(result.transformText.includes('library(readr)'));
  assert.ok(result.transformText.includes('mrmd_read_source <- function(name)'));
  assert.ok(result.transformText.includes('sales_tbl <- mrmd_read_source("sales")'));
  assert.ok(result.transformText.includes('# --- MRMD OPS START ---'));
  assert.ok(result.transformText.includes('identity()'));
  assert.ok(result.transformText.includes('mrmd_write_table(view_tbl, "../_assets/tables/sales-summary/cache.arrow")'));
});

test('compileOps generates sort/filter/formula pipeline code and preview', async () => {
  const engine = createRDplyrEngine();
  const result = await engine.compileOps(createSpec(), [
    { type: 'sort', column: 'Revenue', direction: 'desc' },
    { type: 'filter', expression: 'Revenue > 10' },
    { type: 'formulaColumn', name: 'margin', expression: 'revenue / cost' },
  ]);

  assert.ok(result.transformText.includes('arrange(desc(Revenue))'));
  assert.ok(result.transformText.includes('filter(Revenue > 10)'));
  assert.ok(result.transformText.includes('mutate(margin = revenue / cost)'));
  assert.equal(result.codePreview.language, 'r');
  assert.ok(result.codePreview.code.includes('view_tbl <- sales_tbl |>'));
});

test('compileOps supports analytical operations and advanced patch code generation', async () => {
  const engine = createRDplyrEngine();
  const result = await engine.compileOps(createSpec(), [
    { type: 'groupBy', columns: ['region'] },
    {
      type: 'summarize',
      groups: ['region'],
      measures: [
        { name: 'revenue', expression: 'sum(revenue, na.rm = TRUE)' },
      ],
      groupsMode: 'drop',
    },
    {
      type: 'windowFunction',
      partitionBy: ['region'],
      orderBy: [{ column: 'revenue', direction: 'desc' }],
      function: 'min_rank',
      output: 'rank',
    },
    {
      type: 'rollingWindow',
      orderBy: [{ column: 'date', direction: 'asc' }],
      frame: { before: 6, after: 0 },
      function: 'mean',
      input: 'revenue',
      output: 'avg_7',
    },
    {
      type: 'join',
      source: 'customers',
      joinType: 'left',
      by: [{ left: 'customer_id', right: 'id' }],
    },
    {
      type: 'advancedPatch',
      key: { order_id: 1001 },
      changes: { revenue: 999 },
    },
  ]);

  assert.ok(result.transformText.includes('group_by(region)'));
  assert.ok(result.transformText.includes('summarise('));
  assert.ok(result.transformText.includes('.groups = "drop"'));
  assert.ok(result.transformText.includes('min_rank(desc(revenue))'));
  assert.ok(result.transformText.includes('slider::slide_dbl(revenue, mean, .before = 6, .after = 0, .complete = TRUE)'));
  assert.ok(result.transformText.includes('left_join(customers_tbl, by = c("customer_id" = "id"))'));
  assert.ok(result.transformText.includes('rows_update(tibble(order_id = 1001, revenue = 999), by = c("order_id"))'));
  assert.ok(result.transformText.includes('library(slider)'));
});

test('materialize returns a subprocess contract when no exec is provided', async () => {
  const engine = createRDplyrEngine();
  const result = await engine.materialize(createSpec());

  assert.equal(result.engineId, 'r-dplyr');
  assert.equal(result.mode, 'subprocess-contract');
  assert.equal(result.executable, 'Rscript');
  assert.equal(result.cacheFormat, 'arrow');
  assert.ok(result.scriptText.includes('mrmd_write_table'));
  assert.ok(Array.isArray(result.diagnostics));
  assert.ok(result.diagnostics.some(d => d.code === 'missing-exec'));
});

test('materialize delegates to context.exec when provided', async () => {
  const engine = createRDplyrEngine();
  const result = await engine.materialize(createSpec(), {
    compiled: {
      transformText: '# compiled script',
    },
    exec: async (contract) => {
      assert.equal(contract.executable, 'Rscript');
      assert.equal(contract.scriptText, '# compiled script');
      return {
        rowCount: 3,
        columnNames: ['Region', 'Revenue'],
        rows: [
          { Region: 'North', Revenue: 12.5 },
          { Region: 'South', Revenue: 8.25 },
          { Region: 'West', Revenue: 4.1 },
        ],
      };
    },
  });

  assert.equal(result.engineId, 'r-dplyr');
  assert.equal(result.rowCount, 3);
  assert.equal(result.rows.length, 3);
});

test('createSnapshot generates a tufte-aware markdown snapshot from rows', async () => {
  const engine = createRDplyrEngine();
  const result = await engine.createSnapshot(createSpec({
    view: {
      document: {
        visibleColumns: ['Region', 'Revenue'],
        maxRows: 2,
      },
    },
  }), {
    rowCount: 3,
    rows: [
      { Region: 'North', Revenue: '12.50' },
      { Region: 'South', Revenue: '8.25' },
      { Region: 'West', Revenue: '4.10' },
    ],
    columnNames: ['Region', 'Revenue'],
    tufte: {
      captionAbove: 'Table 1: Sales summary',
      captionBelow: 'Source: internal',
      alignments: { Region: 'left', Revenue: 'decimal' },
      decimalColumns: ['Revenue'],
      columnWidths: { Region: '40%', Revenue: '60%' },
    },
  });

  assert.equal(result.layout, 'tufte');
  assert.equal(result.rowCount, 3);
  assert.equal(result.truncated, true);
  assert.ok(result.markdown.includes('_Table 1: Sales summary_'));
  assert.ok(result.markdown.includes('| :--{40%} | ---{60%}. |'));
  assert.ok(result.markdown.includes('_Source: internal_'));
});
