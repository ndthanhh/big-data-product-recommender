import type { Product, ResolvedRecommendations } from './types';

const PAGE_SIZE = 20;
const methodPriority: Record<string, number> = { session: 0, fpgrowth: 1, tfidf: 2, als_mmr: 3, als: 4, popularity: 5 };

export function combineRecommendationSources(sources: ResolvedRecommendations[], limit = 10, blockedIds: string[] = []): ResolvedRecommendations {
  const runId = sources.find(source => source.runId)?.runId || '';
  const blocked = new Set(blockedIds);
  const candidates = sources.filter(source => source.runId === runId).flatMap(source =>
    source.products.map(product => ({
      product,
      method: source.methods?.[product.product_id] || '',
      requestId: source.requestIds?.[product.product_id] ?? source.recRequestId ?? undefined,
      position: source.positions?.[product.product_id],
    })),
  );
  candidates.sort((a, b) => (methodPriority[a.method] ?? 99) - (methodPriority[b.method] ?? 99));
  const groups = new Map<string, { product: Product; requestId?: string; position?: number }[]>();
  const seen = new Set(blocked);
  for (const item of candidates) {
    if (!item.method || seen.has(item.product.product_id)) continue;
    seen.add(item.product.product_id);
    if (!groups.has(item.method)) groups.set(item.method, []);
    groups.get(item.method)!.push({ product: item.product, requestId: item.requestId, position: item.position });
  }
  const products: Product[] = [];
  const methods: Record<string, string> = {};
  const requestIds: Record<string, string> = {};
  const positions: Record<string, number> = {};
  while (products.length < limit) {
    let added = false;
    for (const [method, group] of groups) {
      const entry = group.shift();
      if (!entry) continue;
      products.push(entry.product);
      methods[entry.product.product_id] = method;
      if (entry.requestId) requestIds[entry.product.product_id] = entry.requestId;
      if (entry.position !== undefined) positions[entry.product.product_id] = entry.position;
      added = true;
      if (products.length === limit) break;
    }
    if (!added) break;
  }
  return { runId, products, methods, requestIds, positions };
}

function hash(text: string) {
  let value = 2166136261;
  for (let i = 0; i < text.length; i++) value = Math.imul(value ^ text.charCodeAt(i), 16777619);
  return value >>> 0;
}

export function catalogPage(products: Product[], recommended: Product[], sessionId: string, visit: number, page: number, recommendationLimit = 10) {
  const ordered = [...products].sort((a, b) => {
    const difference = hash(`${sessionId}:${visit}:${a.product_id}`) - hash(`${sessionId}:${visit}:${b.product_id}`);
    return difference || a.product_id.localeCompare(b.product_id);
  });
  const available = new Set(products.map(p => p.product_id));
  const used = new Set<string>();
  const picks = recommended.filter(p => {
    if (!available.has(p.product_id) || used.has(p.product_id) || used.size >= recommendationLimit) return false;
    used.add(p.product_id);
    return true;
  });
  const random = ordered.filter(p => !used.has(p.product_id));
  const explorationCount = Math.min(random.length, recommendationLimit === 17 ? 3 : PAGE_SIZE - picks.length);
  const pageCount = 1 + Math.ceil((random.length - explorationCount) / PAGE_SIZE);
  if (page === 0) return { items: [...picks, ...random.slice(0, explorationCount)], pageCount, recommendedCount: picks.length };
  const start = explorationCount + (page - 1) * PAGE_SIZE;
  return { items: random.slice(start, start + PAGE_SIZE), pageCount, recommendedCount: 0 };
}
