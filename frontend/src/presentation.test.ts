import { expect, it } from 'vitest';
import { priceLabel, totals } from './presentation';
import type { Product } from './types';
const item = (value: string, source = 'bestbuy'): Product => ({ product_id: 'x:1', name: 'X', source, category_id: 'audio', attributes: { price: value } });
it('sums valid source prices in integer cents without invented currency or NaN', () => {
  expect(totals([item('9.99'), item('99.99'), item('NaN'), item('12', 'unknown')])).toEqual({ values: { USD: 10998 }, missing: 2 });
  expect(priceLabel(item('28.99'))).toBe('US$ 28.99');
  for (const value of ['Infinity', '-1', '0', '1.0oops']) expect(priceLabel(item(value))).toBe('Chưa có giá');
});
