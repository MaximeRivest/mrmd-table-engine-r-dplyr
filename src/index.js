/**
 * mrmd-table-engine-r-dplyr
 *
 * R/dplyr engine plugin for linked tables.
 */

const ENGINE_ID = 'r-dplyr';

const CAPABILITIES = {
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
};

const SUPPORTED_FILE_FORMATS = new Set(['csv', 'tsv', 'parquet', 'arrow', 'feather', 'ipc']);
const SUPPORTED_CACHE_FORMATS = new Set(['csv', 'tsv', 'parquet', 'arrow', 'feather', 'ipc']);
const SUPPORTED_JOIN_TYPES = new Set(['left', 'inner', 'right', 'full', 'semi', 'anti']);
const WINDOW_FUNCTIONS = new Set(['min_rank', 'dense_rank', 'percent_rank', 'cume_dist', 'row_number', 'lag', 'lead', 'cumsum', 'cummean', 'cummin', 'cummax']);
const ROLLING_FUNCTIONS = new Set(['mean', 'sum', 'min', 'max']);

function cloneValue(value) {
  if (Array.isArray(value)) return value.map(cloneValue);
  if (value && typeof value === 'object') {
    const out = {};
    for (const key of Object.keys(value)) out[key] = cloneValue(value[key]);
    return out;
  }
  return value;
}

function diagnostic(level, code, message, path = []) {
  return { level, code, message, path };
}

function warning(code, message, path = []) {
  return diagnostic('warning', code, message, path);
}

function error(code, message, path = []) {
  return diagnostic('error', code, message, path);
}

function sanitizeIdentifier(name) {
  const raw = String(name || '').trim() || 'source';
  const sanitized = raw.replace(/[^A-Za-z0-9_]+/g, '_').replace(/^_+/, '');
  const base = sanitized || 'source';
  return /^[A-Za-z]/.test(base) ? base : `x_${base}`;
}

function sourceVariableName(sourceName) {
  return `${sanitizeIdentifier(sourceName)}_tbl`;
}

function isSafeRName(name) {
  return /^[A-Za-z.][A-Za-z0-9._]*$/.test(name) && name !== 'TRUE' && name !== 'FALSE' && name !== 'NULL';
}

function rName(name) {
  const text = String(name || '').trim();
  if (!text) return '``';
  return isSafeRName(text) ? text : `\`${text.replace(/`/g, '\\`')}\``;
}

function rString(value) {
  return JSON.stringify(String(value));
}

function getPrimarySource(spec) {
  return spec.sources.find(source => source.role === 'primary') || spec.sources[0] || null;
}

function hasKey(spec) {
  return !!(spec?.key?.columns && Array.isArray(spec.key.columns) && spec.key.columns.length > 0);
}

function formatByMapping(by) {
  const pairs = (by || []).map(pair => `${rString(pair.left)} = ${rString(pair.right)}`);
  if (pairs.length === 0) return 'character()';
  return `c(${pairs.join(', ')})`;
}

function formatOrderClause(orderBy = []) {
  return orderBy.map(entry => {
    const column = rName(entry.column);
    return entry.direction === 'desc' ? `desc(${column})` : column;
  }).join(', ');
}

function formatPatchTibble(patchData) {
  const entries = Object.entries(patchData || {}).map(([key, value]) => `${rName(key)} = ${rLiteral(value)}`);
  return `tibble(${entries.join(', ')})`;
}

function rLiteral(value) {
  if (value === null) return 'NULL';
  if (typeof value === 'boolean') return value ? 'TRUE' : 'FALSE';
  if (typeof value === 'number') return Number.isFinite(value) ? String(value) : 'NA_real_';
  if (Array.isArray(value)) return `c(${value.map(rLiteral).join(', ')})`;
  return rString(value);
}

function inferSourceReadExpression(source) {
  const format = (source.format || '').toLowerCase();
  if (source.kind !== 'file') {
    return `stop(${rString(`Unsupported source kind in phase 1: ${source.kind}`)})`;
  }

  switch (format) {
    case 'csv':
      return `readr::read_csv(${rString(source.path)}, show_col_types = FALSE)`;
    case 'tsv':
      return `readr::read_tsv(${rString(source.path)}, show_col_types = FALSE)`;
    case 'parquet':
      return `arrow::read_parquet(${rString(source.path)})`;
    case 'arrow':
    case 'feather':
    case 'ipc':
      return `arrow::read_feather(${rString(source.path)})`;
    default:
      return `stop(${rString(`Unsupported file source format in phase 1: ${format || '(missing)'}`)})`;
  }
}

function inferCacheWriteExpression(spec) {
  const format = (spec.cache?.format || '').toLowerCase();
  const path = rString(spec.cache?.path || 'cache.arrow');

  switch (format) {
    case 'csv':
      return `readr::write_csv(tbl, ${path})`;
    case 'tsv':
      return `readr::write_tsv(tbl, ${path})`;
    case 'parquet':
      return `arrow::write_parquet(tbl, ${path})`;
    case 'arrow':
    case 'feather':
    case 'ipc':
      return `arrow::write_feather(tbl, ${path})`;
    default:
      return `stop(${rString(`Unsupported cache format in phase 1: ${format || '(missing)'}`)})`;
  }
}

function sourceBindingLines(spec) {
  return spec.sources.map(source => `${sourceVariableName(source.name)} <- mrmd_read_source(${rString(source.name)})`);
}

function compileSortOp(op) {
  const column = rName(op.column);
  return `arrange(${op.direction === 'desc' ? `desc(${column})` : column})`;
}

function compileFilterOp(op) {
  return `filter(${op.expression})`;
}

function compileFormulaColumnOp(op) {
  return `mutate(${rName(op.name)} = ${op.expression})`;
}

function compileGroupByOp(op) {
  const columns = (op.columns || []).map(rName).join(', ');
  return `group_by(${columns})`;
}

function compileSummarizeOp(op) {
  const groups = Array.isArray(op.groups) && op.groups.length > 0
    ? `group_by(${op.groups.map(rName).join(', ')}) |>`
    : null;

  const measures = (op.measures || []).map(measure => `  ${rName(measure.name)} = ${measure.expression}`);
  const groupsMode = op.groupsMode ? `,\n  .groups = ${rString(op.groupsMode)}` : '';
  const summariseBody = `summarise(\n${measures.join(',\n')}${groupsMode}\n)`;

  return groups ? `${groups}\n  ${summariseBody}` : summariseBody;
}

function compileWindowFunctionOp(op) {
  const orderClause = formatOrderClause(op.orderBy || []);
  const arrangeStep = orderClause ? `arrange(${orderClause}) |>` : null;
  const partitionStep = Array.isArray(op.partitionBy) && op.partitionBy.length > 0
    ? `group_by(${op.partitionBy.map(rName).join(', ')}) |>`
    : null;

  let expression;
  if (typeof op.expression === 'string' && op.expression.trim() !== '') {
    expression = op.expression.trim();
  } else if (WINDOW_FUNCTIONS.has(op.function)) {
    switch (op.function) {
      case 'lag':
      case 'lead':
      case 'cumsum':
      case 'cummean':
      case 'cummin':
      case 'cummax':
        expression = `${op.function}(${rName(op.input)})`;
        break;
      case 'row_number':
        expression = orderClause ? `row_number(${orderClause})` : 'row_number()';
        break;
      default:
        expression = orderClause ? `${op.function}(${orderClause})` : `${op.function}()`;
        break;
    }
  } else {
    throw new Error(`Unsupported window function: ${op.function}`);
  }

  const steps = [partitionStep, arrangeStep, `mutate(${rName(op.output)} = ${expression})`].filter(Boolean);
  return steps.join('\n  ');
}

function compileRollingWindowOp(op) {
  const orderClause = formatOrderClause(op.orderBy || []);
  if (!orderClause) {
    throw new Error('rollingWindow requires orderBy');
  }
  if (!ROLLING_FUNCTIONS.has(op.function)) {
    throw new Error(`Unsupported rolling function in phase 1: ${op.function}`);
  }

  const before = Number.isInteger(op.frame?.before) ? op.frame.before : 0;
  const after = Number.isInteger(op.frame?.after) ? op.frame.after : 0;
  const complete = op.complete === false ? 'FALSE' : 'TRUE';
  const partitionStep = Array.isArray(op.partitionBy) && op.partitionBy.length > 0
    ? `group_by(${op.partitionBy.map(rName).join(', ')}) |>`
    : null;

  const slideCall = `slider::slide_dbl(${rName(op.input)}, ${op.function}, .before = ${before}, .after = ${after}, .complete = ${complete})`;
  const steps = [
    partitionStep,
    `arrange(${orderClause}) |>`,
    `mutate(${rName(op.output)} = ${slideCall})`,
  ].filter(Boolean);

  return steps.join('\n  ');
}

function compileJoinOp(op) {
  const joinFn = `${op.joinType}_join`;
  if (!SUPPORTED_JOIN_TYPES.has(op.joinType)) {
    throw new Error(`Unsupported join type: ${op.joinType}`);
  }
  return `${joinFn}(${sourceVariableName(op.source)}, by = ${formatByMapping(op.by)})`;
}

function compileBindRowsOp(op) {
  return `bind_rows(${sourceVariableName(op.source)})`;
}

function compileBindColsOp(op) {
  return `bind_cols(${sourceVariableName(op.source)})`;
}

function compileAdvancedPatchOp(op, spec) {
  if (!hasKey(spec)) {
    throw new Error('advancedPatch requires an explicit declared key in the spec');
  }

  const patchData = { ...(op.key || {}), ...(op.changes || {}) };
  const byColumns = spec.key.columns.map(rString).join(', ');
  return `rows_update(${formatPatchTibble(patchData)}, by = c(${byColumns}))`;
}

function compileSnapshotLayoutOp() {
  return '# snapshot layout handled outside the R transform pipeline';
}

function compileRawSourceEditRequestOp() {
  return '# raw source edit requests are handled outside the R transform pipeline';
}

function compileSingleOp(op, spec) {
  switch (op.type) {
    case 'sort':
      return compileSortOp(op);
    case 'filter':
      return compileFilterOp(op);
    case 'formulaColumn':
      return compileFormulaColumnOp(op);
    case 'groupBy':
      return compileGroupByOp(op);
    case 'summarize':
      return compileSummarizeOp(op);
    case 'windowFunction':
      return compileWindowFunctionOp(op);
    case 'rollingWindow':
      return compileRollingWindowOp(op);
    case 'join':
      return compileJoinOp(op);
    case 'bindRows':
      return compileBindRowsOp(op);
    case 'bindCols':
      return compileBindColsOp(op);
    case 'advancedPatch':
      return compileAdvancedPatchOp(op, spec);
    case 'snapshotLayout':
      return compileSnapshotLayoutOp(op);
    case 'rawSourceEditRequest':
      return compileRawSourceEditRequestOp(op);
    default:
      throw new Error(`Unsupported operation type for r-dplyr engine: ${op.type}`);
  }
}

function compileOpList(spec, opList = []) {
  const opsCode = opList.map(op => compileSingleOp(op, spec));
  return opsCode.length > 0 ? opsCode : ['identity()'];
}

function usesSlider(opsCode) {
  return opsCode.some(code => code.includes('slider::'));
}

function buildPipelineCode(spec, opsCode) {
  const primary = getPrimarySource(spec);
  if (!primary) throw new Error('Spec must define at least one source');

  const base = sourceVariableName(primary.name);
  const lines = [`view_tbl <- ${base} |>`, `  ${opsCode.join('\n  |>\n  ')}`];
  return lines.join('\n');
}

function buildHelpersCode(spec) {
  const readCases = spec.sources.map(source => `    ${rString(source.name)} = ${inferSourceReadExpression(source)}`).join(',\n');
  const writeExpr = inferCacheWriteExpression(spec);

  return [
    'mrmd_read_source <- function(name) {',
    '  switch(name,',
    readCases,
    '  )',
    '}',
    '',
    'mrmd_write_table <- function(tbl, path) {',
    '  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)',
    `  ${writeExpr}`,
    '}',
  ].join('\n');
}

function needsArrowLibrary(spec) {
  const cacheFormat = String(spec?.cache?.format || '').toLowerCase();
  if (['arrow', 'feather', 'ipc', 'parquet'].includes(cacheFormat)) {
    return true;
  }

  return (spec?.sources || []).some((source) => {
    const format = String(source?.format || '').toLowerCase();
    return ['arrow', 'feather', 'ipc', 'parquet'].includes(format);
  });
}

function buildTransformText(spec, opsCode) {
  const libraries = ['library(readr)', 'library(dplyr)'];
  if (needsArrowLibrary(spec)) libraries.push('library(arrow)');
  if (usesSlider(opsCode)) libraries.push('library(slider)');

  const sourceBindings = sourceBindingLines(spec);
  const primary = getPrimarySource(spec);
  const base = primary ? sourceVariableName(primary.name) : 'view_tbl';
  const opsBlock = opsCode.length > 0 ? opsCode.join('\n  |>\n  ') : 'identity()';

  return [
    ...libraries,
    '',
    buildHelpersCode(spec),
    '',
    ...sourceBindings,
    '',
    `view_tbl <- ${base} |>`,
    '  # --- MRMD OPS START ---',
    `  ${opsBlock}`,
    '  # --- MRMD OPS END ---',
    '',
    `mrmd_write_table(view_tbl, ${rString(spec.cache.path)})`,
    '',
  ].join('\n');
}

function buildPipelinePreview(spec, opsCode) {
  return {
    language: 'r',
    code: buildPipelineCode(spec, opsCode),
  };
}

function countMarkdownBodyRows(markdown) {
  const lines = String(markdown || '').split(/\r?\n/).filter(Boolean);
  if (lines.length < 2) return 0;
  return Math.max(0, lines.length - 2);
}

function isNumericContent(value) {
  if (typeof value === 'number' && Number.isFinite(value)) return true;
  if (typeof value !== 'string') return false;
  const trimmed = value.trim();
  if (trimmed === '') return false;
  return /^[$€£¥]?\s*-?[\d,]+(?:\.\d+)?\s*[%MKBkmb]?$/.test(trimmed);
}

function escapeCell(value) {
  if (value === null || value === undefined) return '';
  return String(value).replace(/\r?\n/g, ' ').replace(/\|/g, '\\|');
}

function formatCaptionLine(text) {
  const trimmed = String(text || '').trim();
  if (!trimmed) return '';
  if ((trimmed.startsWith('_') && trimmed.endsWith('_')) || (trimmed.startsWith('*') && trimmed.endsWith('*'))) {
    return trimmed;
  }
  return `_${trimmed}_`;
}

function formatWidth(width) {
  if (width === null || width === undefined) return '';
  if (typeof width === 'string' && width.trim() !== '') return `{${width.trim()}}`;
  if (typeof width === 'object' && width && width.value !== undefined && width.unit) {
    return `{${String(width.value)}${String(width.unit)}}`;
  }
  return '';
}

function buildDelimiterCell({ alignment, width, decimal }) {
  const widthPart = formatWidth(width);
  if (decimal) return `---${widthPart}.`;
  switch (alignment) {
    case 'left':
      return `:--${widthPart}`;
    case 'center':
      return `:--${widthPart}:`;
    case 'right':
      return `--${widthPart}:`;
    default:
      return `---${widthPart}`;
  }
}

function normalizeColumnSelection(columns, visibleColumns) {
  if (!Array.isArray(visibleColumns) || visibleColumns.length === 0) return columns;
  const set = new Set(visibleColumns);
  return columns.filter(column => set.has(column));
}

function inferColumns(materializedResult) {
  if (Array.isArray(materializedResult.columns) && materializedResult.columns.length > 0) {
    return materializedResult.columns.map(column => typeof column === 'string' ? column : column.name);
  }
  if (Array.isArray(materializedResult.columnNames) && materializedResult.columnNames.length > 0) {
    return materializedResult.columnNames.slice();
  }
  if (Array.isArray(materializedResult.rows) && materializedResult.rows.length > 0 && materializedResult.rows[0] && typeof materializedResult.rows[0] === 'object' && !Array.isArray(materializedResult.rows[0])) {
    return Object.keys(materializedResult.rows[0]);
  }
  return [];
}

function inferRows(materializedResult, columns) {
  if (!Array.isArray(materializedResult.rows)) return null;
  if (materializedResult.rows.length === 0) return [];

  if (Array.isArray(materializedResult.rows[0])) {
    return materializedResult.rows.map(row => {
      const out = {};
      columns.forEach((column, index) => {
        out[column] = row[index];
      });
      return out;
    });
  }

  return materializedResult.rows.map(row => ({ ...row }));
}

function inferAlignments(columns, rows, options = {}) {
  const explicit = options.alignments || {};
  const decimalColumns = new Set((options.decimalColumns || []).map(String));
  const widths = options.columnWidths || {};

  return columns.map(column => {
    const explicitAlignment = Array.isArray(explicit) ? explicit[columns.indexOf(column)] : explicit[column];
    if (explicitAlignment) {
      return {
        column,
        alignment: explicitAlignment,
        decimal: explicitAlignment === 'decimal' || decimalColumns.has(column),
        width: widths[column],
      };
    }

    const numeric = rows.every(row => row[column] === null || row[column] === undefined || row[column] === '' || isNumericContent(row[column]));
    const decimal = decimalColumns.has(column);
    return {
      column,
      alignment: numeric ? 'right' : null,
      decimal,
      width: widths[column],
    };
  });
}

function serializeMarkdownTable(columns, rows, options = {}) {
  const visibleColumns = normalizeColumnSelection(columns, options.visibleColumns);
  const limitedRows = typeof options.maxRows === 'number' && options.maxRows >= 0
    ? rows.slice(0, options.maxRows)
    : rows;
  const alignmentInfo = inferAlignments(visibleColumns, limitedRows, options);

  const header = `| ${visibleColumns.map(escapeCell).join(' | ')} |`;
  const delimiter = `| ${alignmentInfo.map(info => buildDelimiterCell(info)).join(' | ')} |`;
  const body = limitedRows.map(row => `| ${visibleColumns.map(column => escapeCell(row[column])).join(' | ')} |`);
  const lines = [header, delimiter, ...body];

  const captionAbove = options.captionAbove ? formatCaptionLine(options.captionAbove) : null;
  const captionBelow = options.captionBelow ? formatCaptionLine(options.captionBelow) : null;
  if (captionAbove) lines.unshift(captionAbove);
  if (captionBelow) lines.push(captionBelow);

  return {
    markdown: lines.join('\n'),
    rowCount: limitedRows.length,
    truncated: limitedRows.length !== rows.length,
  };
}

function validateSources(spec, sources) {
  const diagnostics = [];
  const warnings = [];
  const names = new Set();
  let primaryCount = 0;

  for (const source of spec.sources || []) {
    if (names.has(source.name)) {
      diagnostics.push(error('duplicate-source-name', `Duplicate source name \`${source.name}\``, ['sources', source.name]));
    }
    names.add(source.name);

    if (source.role === 'primary') primaryCount++;

    if (source.kind !== 'file') {
      diagnostics.push(error('unsupported-source-kind', `Phase-1 r-dplyr engine only supports file sources; got \`${source.kind}\``, ['sources', source.name, 'kind']));
    }

    if (!SUPPORTED_FILE_FORMATS.has(String(source.format || '').toLowerCase())) {
      diagnostics.push(error('unsupported-source-format', `Unsupported file source format for r-dplyr phase 1: \`${source.format || '(missing)'}\``, ['sources', source.name, 'format']));
    }
  }

  if (primaryCount === 0 && spec.sources?.length) {
    warnings.push(warning('missing-primary-source', 'No source marked as primary; the first source will be used as the base pipeline input', ['sources']));
  }

  if (spec.transform?.path && !String(spec.transform.path).endsWith('.R')) {
    warnings.push(warning('transform-extension', 'Transform path does not end with `.R` for the r-dplyr engine', ['transform', 'path']));
  }

  if (!SUPPORTED_CACHE_FORMATS.has(String(spec.cache?.format || '').toLowerCase())) {
    diagnostics.push(error('unsupported-cache-format', `Unsupported cache format for r-dplyr phase 1: \`${spec.cache?.format || '(missing)'}\``, ['cache', 'format']));
  }

  if (Array.isArray(sources) && sources.length === 0) {
    diagnostics.push(error('no-sources', 'Engine received no inspected sources', ['sources']));
  }

  return { diagnostics, warnings };
}

function buildMaterializationContract(spec, context = {}) {
  const transformText = context.compiled?.transformText || buildTransformText(spec, ['identity()']);
  return {
    engineId: ENGINE_ID,
    mode: 'subprocess-contract',
    executable: context.rscriptExecutable || 'Rscript',
    args: Array.isArray(context.rscriptArgs) && context.rscriptArgs.length > 0 ? context.rscriptArgs.slice() : ['--vanilla'],
    cwd: context.cwd || context.projectRoot,
    env: cloneValue(context.env || {}),
    scriptText: transformText,
    transformPath: spec.transform.path,
    cachePath: spec.cache.path,
    cacheFormat: spec.cache.format,
    sources: cloneValue(spec.sources),
  };
}

export function createRDplyrEngine(options = {}) {
  return {
    id() {
      return ENGINE_ID;
    },

    displayName() {
      return 'R / dplyr';
    },

    capabilities() {
      return cloneValue(CAPABILITIES);
    },

    async validateSpec(spec, sources) {
      if (spec.engine !== ENGINE_ID) {
        return {
          diagnostics: [error('wrong-engine', `Spec engine must be \`${ENGINE_ID}\` for this engine`, ['engine'])],
          warnings: [],
        };
      }

      return validateSources(spec, sources);
    },

    async scaffoldTransform(spec) {
      const opsCode = ['identity()'];
      return {
        transformText: buildTransformText(spec, opsCode),
        codePreview: buildPipelinePreview(spec, opsCode),
      };
    },

    async compileOps(spec, opList = []) {
      const opsCode = compileOpList(spec, opList);
      return {
        updatedSpec: cloneValue(spec),
        opsCode,
        transformText: buildTransformText(spec, opsCode),
        codePreview: buildPipelinePreview(spec, opsCode),
      };
    },

    async previewCode(spec, opList = [], context = {}) {
      if (context.compileResult?.codePreview) {
        return cloneValue(context.compileResult.codePreview);
      }
      const opsCode = compileOpList(spec, opList);
      return buildPipelinePreview(spec, opsCode);
    },

    async materialize(spec, context = {}) {
      if (context.materializedResult) {
        return {
          engineId: ENGINE_ID,
          cachePath: spec.cache.path,
          ...cloneValue(context.materializedResult),
        };
      }

      const contract = buildMaterializationContract(spec, context);
      if (typeof context.exec === 'function') {
        const executed = await context.exec(contract);
        return {
          engineId: ENGINE_ID,
          cachePath: spec.cache.path,
          ...cloneValue(executed || {}),
        };
      }

      return {
        engineId: ENGINE_ID,
        cachePath: spec.cache.path,
        ...contract,
        diagnostics: [warning('missing-exec', 'No `exec` function was provided; returning subprocess materialization contract instead of executed result', [])],
      };
    },

    async createSnapshot(spec, materializedResult, snapshotOptions = {}) {
      if (typeof materializedResult?.markdown === 'string' && materializedResult.markdown.trim() !== '') {
        return {
          markdown: materializedResult.markdown,
          rowCount: materializedResult.rowCount ?? countMarkdownBodyRows(materializedResult.markdown),
          truncated: !!materializedResult.truncated,
          layout: materializedResult.layout || 'tufte',
        };
      }

      const columns = inferColumns(materializedResult);
      const rows = inferRows(materializedResult, columns);
      if (columns.length === 0 || rows === null) {
        throw new Error('createSnapshot requires `materializedResult.markdown` or tabular `rows` + columns/columnNames');
      }

      const viewDocument = spec.view?.document || {};
      const tufte = materializedResult?.tufte || {};
      const optionsForSerialization = {
        visibleColumns: snapshotOptions.visibleColumns || viewDocument.visibleColumns,
        maxRows: snapshotOptions.maxRows ?? viewDocument.maxRows,
        captionAbove: snapshotOptions.captionAbove ?? tufte.captionAbove,
        captionBelow: snapshotOptions.captionBelow ?? tufte.captionBelow,
        alignments: snapshotOptions.alignments || tufte.alignments,
        decimalColumns: snapshotOptions.decimalColumns || tufte.decimalColumns,
        columnWidths: snapshotOptions.columnWidths || tufte.columnWidths,
      };

      const serialized = serializeMarkdownTable(columns, rows, optionsForSerialization);
      return {
        markdown: serialized.markdown,
        rowCount: materializedResult.rowCount ?? serialized.rowCount,
        truncated: serialized.truncated,
        layout: 'tufte',
      };
    },
  };
}

export default {
  ENGINE_ID,
  createRDplyrEngine,
};
