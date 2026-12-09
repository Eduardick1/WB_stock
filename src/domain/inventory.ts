import type { Audit, Duplicate, QuantityKind } from './model.js';
import { issue } from './issues.js';

const maximum = String(Number.MAX_SAFE_INTEGER);
export function classifyQuantity(raw: string): { kind: QuantityKind; amount: number | null } {
  const value = raw.trim();
  if (!value) return { kind: 'empty', amount: null };
  if (/^[+-]?(?:[0-9]+[,.][0-9]*|[0-9]*[,.][0-9]+)$/.test(value)) return { kind: 'fractional', amount: null };
  if (/^-[0-9]+$/.test(value)) return { kind: 'negative', amount: null };
  if (!/^\+?[0-9]+$/.test(value)) return { kind: 'non_numeric', amount: null };
  const digits = value.replace(/^\+/, '').replace(/^0+/, '') || '0';
  if (digits.length > maximum.length || (digits.length === maximum.length && digits > maximum)) return { kind: 'out_of_range', amount: null };
  return { kind: digits === '0' ? 'zero' : 'positive', amount: Number(digits) };
}
export const safeIdentifier = (value: string): string => /^[0-9]{1,64}$/.test(value) ? value : '[identifier]';

/** A streaming fold used by both the service and the audit command. */
export class InventoryAccumulator {
  private readonly result: Audit = { rows: 0, uniqueBarcodes: 0, quantities: { positive: 0, zero: 0, negative: 0, fractional: 0, non_numeric: 0, empty: 0, out_of_range: 0 }, duplicates: [], issues: [], entries: [], quarantinedBarcodes: [] };
  private readonly groups = new Map<string, { amount: number | null; value: number | string; valid: boolean; lines: number[]; duplicate: Duplicate | null }>();
  private finished = false;
  add(fields: readonly string[], line: number): void {
    this.result.rows++;
    const barcode = fields[0] ?? ''; const raw = fields[1];
    const properWidth = fields.length === 2 && raw !== undefined;
    const quantity = properWidth ? classifyQuantity(raw) : null;
    const validBarcode = barcode.length > 0 && barcode === barcode.trim();
    if (!properWidth) this.result.issues.push(issue('field_count', { line, barcode: safeIdentifier(barcode) }));
    if (!validBarcode) this.result.issues.push(issue('invalid_barcode', { line }));
    if (quantity) {
      this.result.quantities[quantity.kind]++;
      if (quantity.kind !== 'positive' && quantity.kind !== 'zero') this.result.issues.push(issue(`quantity_${quantity.kind}`, { line, barcode: safeIdentifier(barcode) }));
    }
    const amount = quantity?.amount ?? null;
    const valid = properWidth && validBarcode && amount !== null;
    const value = amount ?? raw ?? '';
    const group = this.groups.get(barcode);
    if (!group) this.groups.set(barcode, { amount, value, valid, lines: [line], duplicate: null });
    else {
      if (!group.duplicate) {
        group.duplicate = { barcode: safeIdentifier(barcode), lines: [...group.lines], amounts: [group.amount], conflict: false };
        this.result.duplicates.push(group.duplicate);
      }
      group.lines.push(line); group.duplicate.lines.push(line); group.duplicate.amounts.push(amount);
      group.duplicate.conflict ||= value !== group.value;
      group.valid &&= valid && value === group.value;
    }
  }
  finish(): Audit {
    if (this.finished) return this.result;
    this.finished = true;
    this.result.uniqueBarcodes = this.groups.size;
    const diagnosedLines = new Set(this.result.issues.map(i => i.line));
    for (const [barcode, group] of this.groups) {
      if (group.valid && group.amount !== null) this.result.entries.push({ barcode, amount: group.amount, lines: [...group.lines] });
      else {
        this.result.quarantinedBarcodes.push(barcode);
        for (const line of group.lines) {
          if (group.duplicate?.conflict) this.result.issues.push(issue('duplicate_conflict', { line, barcode: safeIdentifier(barcode) }));
          else if (!diagnosedLines.has(line)) this.result.issues.push(issue('barcode_quarantined', { line, barcode: safeIdentifier(barcode) }));
        }
      }
    }
    return this.result;
  }
}
