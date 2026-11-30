import type { Product, ResolvedRecommendations } from './types';

const PAGE_SIZE = 20;
const methodPriority: Record<string, number> = { session: 0, fpgrowth: 1, tfidf: 2, als_mmr: 3, als: 4, popularity: 5 };

export function combineRecommendationSources(sources: ResolvedRecommendations[], limit = 10, blockedIds: string[] = []): ResolvedRecommendations {
  const runId = sources.find(source => source.runId)?.runId || '';
  const blocked = new Set(blockedIds);
  const candidates = sources.filter(source => source.runId === runId).flatMap(source => source.products.map(product => ({ product, method: source.methods?.[product.product_id] || '' })));
  candidates.sort((a, b) => (methodPriority[a.method] ?? 99) - (methodPriority[b.method] ?? 99));
  const groups = new Map<string, Product[]>();
  const seen = new Set(blocked);
  for (const { product, method } of candidates) {
    if (!method || seen.has(product.product_id)) continue;
    seen.add(product.product_id);
    if (!groups.has(method)) groups.set(method, []);
    groups.get(method)!.push(product);
  }
  const products: Product[] = [];
  const methods: Record<string, string> = {};
  while (products.length < limit) {
    let added = false;
    for (const [method, group] of groups) {
      const product = group.shift();
      if (!product) continue;
      products.push(product);
      methods[product.product_id] = method;
      added = true;
      if (products.length === limit) break;
    }
    if (!added) break;
  }
  return { runId, products, methods };
}

function hash(text: string) {
  let value = 2166136261;
  for (let i = 0; i < text.length; i++) value = Math.imul(value ^ text.charCodeAt(i), 16777619);
  return value >>> 0;
}

export function catalogPage(products: Product[], recommended: Product[], sessionId: string, visit: number, page: number) {
  const ordered = [...products].sort((a, b) => {
    const difference = hash(`${sessionId}:${visit}:${a.product_id}`) - hash(`${sessionId}:${visit}:${b.product_id}`);
    return difference || a.product_id.localeCompare(b.product_id);
  });
  const available = new Set(products.map(p => p.product_id));
  const used = new Set<string>();
  const picks = recommended.filter(p => {
    if (!available.has(p.product_id) || used.has(p.product_id) || used.size >= 10) return false;
    used.add(p.product_id);
    return true;
  });
  const random = ordered.filter(p => !used.has(p.product_id));
  if (page === 0) return { items: [...picks, ...random.slice(0, PAGE_SIZE - picks.length)], pageCount: Math.max(1, Math.ceil(products.length / PAGE_SIZE)), recommendedCount: picks.length };
  const start = PAGE_SIZE - picks.length + (page - 1) * PAGE_SIZE;
  return { items: random.slice(start, start + PAGE_SIZE), pageCount: Math.max(1, Math.ceil(products.length / PAGE_SIZE)), recommendedCount: 0 };
}
