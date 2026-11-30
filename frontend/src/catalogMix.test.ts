import { expect, it } from 'vitest';
import { catalogPage, combineRecommendationSources } from './catalogMix';
import type { Product } from './types';

const products: Product[] = Array.from({ length: 60 }, (_, i) => ({ product_id: `sample:${i}`, name: `Product ${i}`, category_id: 'audio', source: 'sample', attributes: {} }));

it('uses seventeen recommendations after interactions and keeps pagination unique', () => {
  const recommended = products.slice(20, 37);
  const pages = [0, 1, 2].map(page => catalogPage(products, recommended, 'session-1', 1, page, 17));
  expect(pages[0].recommendedCount).toBe(17);
  expect(pages[0].items).toHaveLength(20);
  expect(pages[0].items.slice(0, 17)).toEqual(recommended);
  expect(new Set(pages.flatMap(page => page.items.map(p => p.product_id))).size).toBe(60);
});

it('keeps only three exploration cards when recommendations are scarce', () => {
  const pages = Array.from({ length: 4 }, (_, page) => catalogPage(products, products.slice(0, 4), 'session-1', 1, page, 17));
  expect(pages[0].items).toHaveLength(7);
  expect(pages[0].recommendedCount).toBe(4);
  expect(pages[0].pageCount).toBe(4);
  expect(new Set(pages.flatMap(page => page.items.map(p => p.product_id))).size).toBe(60);
});

it('mixes ten recommendations with ten fresh products and pages without duplicates', () => {
  const recommended = products.slice(20, 30);
  const first = catalogPage(products, recommended, 'session-1', 1, 0);
  const second = catalogPage(products, recommended, 'session-1', 1, 1);
  const third = catalogPage(products, recommended, 'session-1', 1, 2);
  expect(first.recommendedCount).toBe(10);
  expect(first.items).toHaveLength(20);
  expect(first.items.slice(0, 10).map(p => p.product_id)).toEqual(recommended.map(p => p.product_id));
  expect(new Set([...first.items, ...second.items, ...third.items].map(p => p.product_id)).size).toBe(60);
  expect(catalogPage(products, [], 'session-1', 0, 0).items).toHaveLength(20);
  expect(catalogPage(products, [], 'session-1', 0, 0).items.map(p => p.product_id)).not.toEqual(products.slice(0, 20).map(p => p.product_id));
});

it('takes one candidate per available algorithm before filling ten slots', () => {
  const source = (method: string, ids: number[], runId = 'run1') => ({ runId, products: ids.map(i => products[i]), methods: Object.fromEntries(ids.map(i => [`sample:${i}`, method])) });
  const combined = combineRecommendationSources([
    source('popularity', [0, 1, 2, 3, 4]),
    source('session', [0, 5, 6]),
    source('als_mmr', [7, 8, 9]),
    source('tfidf', [10, 11]),
    source('fpgrowth', [12, 13]),
    source('tfidf', [14], 'old-run'),
  ], 10, ['sample:6']);
  expect(combined.products).toHaveLength(10);
  expect(new Set(combined.products.map(p => p.product_id)).size).toBe(10);
  expect(combined.products.map(p => combined.methods?.[p.product_id]).slice(0, 5)).toEqual(['session', 'fpgrowth', 'tfidf', 'als_mmr', 'popularity']);
  expect(combined.methods?.['sample:0']).toBe('session');
  expect(combined.products.map(p => p.product_id)).not.toContain('sample:6');
  expect(combined.products.map(p => p.product_id)).not.toContain('sample:14');
  const page = catalogPage(products, combined.products, 'session-1', 1, 0);
  expect(page.recommendedCount).toBe(10);
  expect(page.items).toHaveLength(20);
});

it('keeps a batch candidate beyond the first ten when session candidates overlap', () => {
  const same = products.slice(0, 10);
  const combined = combineRecommendationSources([
    { runId: 'run1', products: same, methods: Object.fromEntries(same.map(p => [p.product_id, 'session'])) },
    { runId: 'run1', products: [...same, products[10]], methods: Object.fromEntries([...same, products[10]].map(p => [p.product_id, 'als_mmr'])) },
  ]);
  expect(combined.products.some(p => p.product_id === products[10].product_id)).toBe(true);
  expect(combined.methods?.[products[10].product_id]).toBe('als_mmr');
});
