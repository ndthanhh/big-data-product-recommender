import { expect, it } from 'vitest';
import { catalogPage } from './catalogMix';
import type { Product } from './types';

const products: Product[] = Array.from({ length: 60 }, (_, i) => ({ product_id: `sample:${i}`, name: `Product ${i}`, category_id: 'audio', source: 'sample', attributes: {} }));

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
