import type { Product } from './types';

const PAGE_SIZE = 20;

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
