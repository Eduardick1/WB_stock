import { parseArgs } from 'node:util';
import { CsvSource } from '../infrastructure/csv-source.js';
import { writeJson } from '../infrastructure/safety.js';
import { AppError, errorCode } from '../domain/model.js';

export async function auditMain(): Promise<number> {
  const args = parseArgs({ options: { path: { type: 'string' }, json: { type: 'boolean' } } });
  if (!args.values.path) throw new AppError('csv_path_required');
  const audit = await new CsvSource().read(args.values.path, new AbortController().signal);
  writeJson({ rows: audit.rows, unique_barcodes: audit.uniqueBarcodes, quantities: audit.quantities, duplicate_groups: audit.duplicates,
    candidates_for_mapping: audit.entries.length, unique_zero_candidates: audit.entries.filter(entry => entry.amount === 0).length,
    issues: audit.issues, has_errors: audit.issues.length > 0, syntactically_valid_nonnegative_rows: audit.quantities.positive + audit.quantities.zero });
  return audit.issues.length ? 2 : 0;
}
if (import.meta.main) void auditMain().then(code => { process.exitCode = code; }).catch(error => { writeJson({ status: 'error', code: errorCode(error) }); process.exitCode = 1; });
