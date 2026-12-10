import type { Audit, Catalog, Observation, Plan,Origin } from './model.js';
import { safeIdentifier } from './inventory.js';
import { issue } from './issues.js';

export function buildPlan(audit: Audit, catalog: Catalog | null, warehouseId: number | null, observations: readonly Observation[]): Plan {
  const plan: Plan = { targets: [], issues: [...audit.issues], reasons: [] };
  if (!catalog) plan.reasons.push('catalog_unavailable');
  if (warehouseId === null) plan.reasons.push('warehouse_not_configured');
  if (!catalog || warehouseId === null) return plan;
  const aliases = new Map<string, Set<number>>();
  for (const size of catalog.sizes) for (const barcode of size.barcodes) {
    const ids = aliases.get(barcode) ?? new Set<number>(); ids.add(size.chrtId); aliases.set(barcode, ids);
  }
  const amounts = new Map<number, Set<number>>();
  const sourceLines = new Map<number, number[]>();
  const origins=new Map<number,Origin[]>();
  const quarantinedSizes = new Set<number>();
  for (const barcode of audit.quarantinedBarcodes) for (const id of aliases.get(barcode) ?? []) quarantinedSizes.add(id);
  for (const entry of audit.entries) {
    const ids = aliases.get(entry.barcode);
    if (!ids || ids.size !== 1) {
      for (const line of entry.lines) plan.issues.push(issue(ids ? 'ambiguous_barcode' : 'barcode_not_in_catalog', { line, barcode: safeIdentifier(entry.barcode) }));
      if (ids) for (const id of ids) quarantinedSizes.add(id);
      continue;
    }
    const id = ids.values().next().value;
    if (id === undefined) continue;
    const values = amounts.get(id) ?? new Set<number>(); values.add(entry.amount); amounts.set(id, values);
    const lines = sourceLines.get(id) ?? []; for (const line of entry.lines) lines.push(line); sourceLines.set(id, lines);
    const refs=origins.get(id)??[];for(const line of entry.lines)refs.push({barcode:entry.barcode,line});origins.set(id,refs);
  }
  const current = new Map(observations.map(o => [o.chrtId, o.amount]));
  for (const [chrtId, values] of amounts) {
    if (quarantinedSizes.has(chrtId) || values.size !== 1) {
      for (const ref of origins.get(chrtId)??[]) plan.issues.push(issue(quarantinedSizes.has(chrtId) ? 'size_has_quarantined_alias' : 'size_alias_conflict', { line:ref.line,barcode:safeIdentifier(ref.barcode) }));
      continue;
    }
    const amount = values.values().next().value;
    if(amount!==undefined&&amount>100000){
      for(const ref of origins.get(chrtId)??[])plan.issues.push(issue('wb_quantity_out_of_range',{line:ref.line,barcode:safeIdentifier(ref.barcode)}));
      continue;
    }
    if (amount !== undefined) plan.targets.push({ warehouseId, chrtId, amount, current: current.get(chrtId) ?? null,origins:origins.get(chrtId)??[] });
  }
  plan.targets.sort((a, b) => a.amount - b.amount || a.chrtId - b.chrtId);
  // Neither absence in a partial CSV nor a missing WB observation generates a zero.
  return plan;
}
