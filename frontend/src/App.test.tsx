import { StrictMode } from 'react';
import { cleanup, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import App from './App';
import { ApiClient } from './api';
import { ShopStore } from './store';
import { Recommendations } from './components';
import type { Product } from './types';

const product: Product = { product_id: 'bestbuy:1010004', source: 'bestbuy', name: 'DisplayPort adapter', category_id: 'computers_tablets', attributes: { price: '28.99' } };
const rows = (products: Product[], method: string) => ({ run_id: 'run1', items: products.map((p, i) => ({ product_id: p.product_id, rank: i + 1, score: 1, method })) });
beforeEach(() => { sessionStorage.clear(); window.scrollTo = vi.fn(); });
afterEach(cleanup);

function setup() {
  const store = new ShopStore(sessionStorage);
  const client = new ApiClient();
  vi.spyOn(client, 'catalog').mockResolvedValue({ items: [product, { ...product, product_id: 'bestbuy:2', name: 'Audio microphone', category_id: 'audio' }] });
  vi.spyOn(client, 'popularRows').mockResolvedValue(rows([product], 'popularity'));
  vi.spyOn(client, 'personalizedRows').mockResolvedValue(rows([], 'als_mmr'));
  vi.spyOn(client, 'substitutesRows').mockResolvedValue(rows([], 'tfidf'));
  vi.spyOn(client, 'complementsRows').mockResolvedValue(rows([], 'fpgrowth'));
  vi.spyOn(client, 'personalized').mockResolvedValue({ runId: 'run1', products: [] });
  vi.spyOn(client, 'substitutes').mockResolvedValue({ runId: 'run1', products: [] });
  vi.spyOn(client, 'complements').mockResolvedValue({ runId: 'run1', products: [] });
  vi.spyOn(client, 'evaluation').mockResolvedValue({ run_id: 'eval1', dataset_version: 'ds1', created_at: '2026-11-01T00:00:00Z', split: {}, k: 10, metrics: [{ split: 'test', model: 'als_mmr', cohort: 'all', status: 'ok', recall_at_10: 0.4, ndcg_at_10: 0.3, coverage: 0.2, ild: 0.5, fallback_rate: 0.1 }], complements: [{ split: 'test', status: 'ok', carts: 10, hit_at_10: 0.6, carts_with_prediction: 0.8, rules: 12, baskets_fit: 20, baskets_single_item: 1 }], samples: { test: { users: 10, labels: 12 } }, timings: [] });
  const send = vi.spyOn(client, 'event').mockImplementation(async event => ({ event_id: event.event_id }));
  vi.spyOn(client, 'order').mockImplementation(async order => ({ order_id: order.order_id, status: 'completed', product_ids: order.product_ids, created_at: new Date().toISOString() }));
  render(<StrictMode><App store={store} client={client} /></StrictMode>);
  return { store, client, send, user: userEvent.setup() };
}

it('updates cart immediately, sends only one add event and does not reload catalog', async () => {
  const { user, store, client, send } = setup();
  const add = await screen.findByRole('button', { name: 'Thêm vào giỏ: DisplayPort adapter' });
  const loads = vi.mocked(client.catalog).mock.calls.length;
  await user.click(add);
  expect(screen.getByRole('button', { name: 'Giỏ hàng, 1 sản phẩm' })).toBeVisible();
  expect(store.getSnapshot().selected).toBeNull();
  await waitFor(() => expect(send).toHaveBeenCalledTimes(1));
  expect(send.mock.calls[0][0].event_type).toBe('add_to_cart');
  expect(screen.getByRole('button', { name: 'Đã trong giỏ: DisplayPort adapter' })).toBeDisabled();
  await user.click(screen.getByRole('button', { name: 'Giỏ hàng, 1 sản phẩm' }));
  expect(screen.getByRole('heading', { name: 'Tóm tắt giỏ hàng' })).toBeVisible();
  expect(screen.getAllByText('US$ 28.99')).toHaveLength(2);
  await user.click(screen.getByRole('button', { name: 'Bỏ khỏi giỏ: DisplayPort adapter' }));
  expect(screen.getByText('Giỏ hàng đang chờ món đồ đầu tiên')).toBeVisible();
  expect(client.catalog).toHaveBeenCalledTimes(loads);
  expect(send).toHaveBeenCalledTimes(1);
});

it('chooses a random trained user from PostgreSQL for the demo', async () => {
  const { user, store, client } = setup();
  vi.spyOn(client, 'randomTrainedUser').mockResolvedValue({ user_id: 'u_syn_0007', run_id: 'run1' });
  await user.click(screen.getByRole('button', { name: 'Thiết lập người dùng' }));
  await user.click(screen.getByRole('button', { name: 'Chọn người dùng mẫu' }));
  await waitFor(() => expect(store.getSnapshot().userId).toBe('u_syn_0007'));
  expect(screen.getByRole('button', { name: 'Thiết lập người dùng' })).toHaveTextContent('u_syn_0007');
  expect(store.getSnapshot().page).toBe('catalog');
  expect(client.popularRows).toHaveBeenCalled();
  expect(client.personalizedRows).not.toHaveBeenCalled();
  expect(client.randomTrainedUser).toHaveBeenCalledTimes(1);
});

it('shows offline evaluation metrics without changing the serving catalog', async () => {
  const { user, client } = setup();
  await user.click(screen.getByRole('button', { name: 'Đánh giá mô hình' }));
  expect(await screen.findByRole('heading', { name: 'Chất lượng gợi ý' })).toBeVisible();
  expect(screen.getByText('40.0%')).toBeVisible();
  expect(screen.getByText('Hit@10: 60.0%')).toBeVisible();
  expect(client.evaluation).toHaveBeenCalledTimes(1);
});

it('search and category navigation never create behavioral events', async () => {
  const { user, send, client } = setup();
  await screen.findByRole('button', { name: 'Xem DisplayPort adapter' });
  await user.type(screen.getByRole('textbox', { name: 'Tìm kiếm sản phẩm' }), 'microphone');
  await waitFor(() => expect(screen.queryByRole('button', { name: 'Xem DisplayPort adapter' })).not.toBeInTheDocument());
  expect(screen.getByRole('button', { name: 'Xem Audio microphone' })).toBeVisible();
  await user.click(screen.getByRole('button', { name: 'Xóa tìm kiếm' }));
  await user.click(screen.getByRole('button', { name: 'Máy tính & tablet' }));
  await waitFor(() => expect(screen.queryByRole('button', { name: 'Xem Audio microphone' })).not.toBeInTheDocument());
  expect(send).not.toHaveBeenCalled();
  expect(client.substitutes).not.toHaveBeenCalled();
  expect(client.complements).not.toHaveBeenCalled();
});

it('opening a product records one view despite StrictMode', async () => {
  const { user, send, client } = setup();
  await user.click(await screen.findByRole('button', { name: 'Xem DisplayPort adapter' }));
  expect(screen.getByRole('heading', { name: 'DisplayPort adapter', level: 1 })).toBeVisible();
  await waitFor(() => expect(send).toHaveBeenCalledTimes(1));
  expect(send.mock.calls.map(([event]) => event.event_type)).toEqual(['view']);
  expect(new Set(send.mock.calls.map(([event]) => event.event_id)).size).toBe(1);
  expect(client.substitutes).toHaveBeenCalled();
});

it('completes an order from cart and confirms its ID', async () => {
  const { user, client } = setup();
  await user.click(await screen.findByRole('button', { name: 'Thêm vào giỏ: DisplayPort adapter' }));
  await user.click(screen.getByRole('button', { name: 'Giỏ hàng, 1 sản phẩm' }));
  await user.click(screen.getByRole('button', { name: 'Đặt hàng' }));
  await waitFor(() => expect(client.order).toHaveBeenCalledTimes(1));
  expect(await screen.findByText(/Đặt hàng thành công/)).toBeVisible();
  expect(screen.getByRole('button', { name: 'Giỏ hàng, 0 sản phẩm' })).toBeVisible();
  vi.mocked(client.complementsRows).mockClear();
  await user.click(screen.getByRole('button', { name: 'Khám phá sản phẩm' }));
  await waitFor(() => expect(client.complementsRows).toHaveBeenCalledWith([product.product_id], 50));
});

it('returns to All with popularity after changing user from a category', async () => {
  const { user, store, client } = setup();
  await user.click(screen.getByRole('button', { name: 'Máy tính & tablet' }));
  await user.click(screen.getByRole('button', { name: 'Thiết lập người dùng' }));
  await user.clear(screen.getByRole('textbox', { name: 'Mã người dùng' }));
  await user.type(screen.getByRole('textbox', { name: 'Mã người dùng' }), 'u_syn_0007');
  await user.click(screen.getByRole('button', { name: 'Áp dụng' }));
  expect(store.getSnapshot().page).toBe('catalog');
  expect(screen.getByRole('button', { name: 'Tất cả' })).toHaveClass('selected');
  expect(await screen.findByText('1 sản phẩm phổ biến · 1 sản phẩm khám phá')).toBeVisible();
  expect(client.personalizedRows).not.toHaveBeenCalled();
});

it('starts with ten popular and ten random cards, then mixes available algorithms on All', async () => {
  const store = new ShopStore(sessionStorage);
  const client = new ApiClient();
  const products: Product[] = Array.from({ length: 40 }, (_, i) => ({ ...product, product_id: `bestbuy:${i}`, name: `Product ${i}` }));
  vi.spyOn(client, 'catalog').mockResolvedValue({ items: products });
  vi.spyOn(client, 'popularRows').mockResolvedValue(rows(products.slice(10, 20), 'popularity'));
  const personalized = vi.spyOn(client, 'personalizedRows').mockImplementation(async (_user, session) => rows(session ? products.slice(30, 40) : products.slice(20, 30), session ? 'session' : 'als_mmr'));
  vi.spyOn(client, 'substitutesRows').mockResolvedValue(rows(products.slice(0, 10), 'tfidf'));
  vi.spyOn(client, 'substitutes').mockResolvedValue({ runId: 'run1', products: [] });
  vi.spyOn(client, 'complements').mockResolvedValue({ runId: 'run1', products: [] });
  const productLookup = vi.spyOn(client, 'product');
  vi.spyOn(client, 'event').mockImplementation(async event => ({ event_id: event.event_id }));
  const user = userEvent.setup();
  render(<StrictMode><App store={store} client={client} /></StrictMode>);
  await screen.findByText('10 sản phẩm phổ biến · 10 sản phẩm khám phá');
  expect(personalized).not.toHaveBeenCalled();
  expect(document.querySelectorAll('#catalog .product-card')).toHaveLength(20);
  expect([...document.querySelectorAll('#catalog .product-card')].slice(0, 10).map(card => card.querySelector('.recommendation-method')?.textContent)).toEqual(Array(10).fill('Thuật toán: Phổ biến'));
  await user.click(screen.getAllByRole('button', { name: /^Xem Product / })[10]);
  await user.click(screen.getByRole('button', { name: 'Khám phá sản phẩm' }));
  await waitFor(() => expect(personalized).toHaveBeenCalledWith('u1', store.getSnapshot().sessionId, 50));
  await screen.findByText('17 gợi ý từ các thuật toán · 3 sản phẩm khám phá');
  const cards = [...document.querySelectorAll('#catalog .product-card')];
  expect(cards).toHaveLength(20);
  expect(cards.filter(card => card.querySelector('.recommendation-method')?.textContent?.startsWith('Thuật toán:'))).toHaveLength(17);
  expect(new Set(cards.slice(0, 17).map(card => card.querySelector('.recommendation-method')?.textContent))).toEqual(new Set(['Thuật toán: Kết hợp theo phiên', 'Thuật toán: TF-IDF', 'Thuật toán: ALS + MMR', 'Thuật toán: Phổ biến']));
  expect(new Set(cards.map(card => card.querySelector('.product-title')?.textContent)).size).toBe(20);
  expect(productLookup).not.toHaveBeenCalled();
  await user.click(screen.getByRole('button', { name: 'Giỏ hàng của tôi' }));
  expect(screen.queryByRole('heading', { name: 'Dành riêng cho bạn' })).not.toBeInTheDocument();
});

it('waits for all catalog pages before showing the ten popular cards', async () => {
  const store = new ShopStore(sessionStorage);
  const client = new ApiClient();
  const products: Product[] = Array.from({ length: 120 }, (_, i) => ({ ...product, product_id: `bestbuy:${i}`, name: `Product ${i}` }));
  let finishCatalog!: (value: { items: Product[] }) => void;
  vi.spyOn(client, 'catalog').mockImplementation(offset => offset === 0
    ? Promise.resolve({ items: products.slice(0, 100) })
    : new Promise(resolve => { finishCatalog = resolve; }));
  vi.spyOn(client, 'popularRows').mockResolvedValue(rows(products.slice(110, 120), 'popularity'));
  vi.spyOn(client, 'event').mockImplementation(async event => ({ event_id: event.event_id }));
  render(<StrictMode><App store={store} client={client} /></StrictMode>);
  await waitFor(() => expect(client.catalog).toHaveBeenCalledTimes(2));
  expect(client.popularRows).not.toHaveBeenCalled();
  expect(document.querySelectorAll('#catalog article.product-card')).toHaveLength(0);
  expect(screen.getByText('Đang tải danh mục và gợi ý...')).toBeVisible();
  finishCatalog({ items: products.slice(100) });
  expect(await screen.findByText('10 sản phẩm phổ biến · 10 sản phẩm khám phá')).toBeVisible();
  expect(document.querySelectorAll('#catalog article.product-card')).toHaveLength(20);
});

it('shows a retry notice when one recommendation algorithm fails', async () => {
  const { user, client } = setup();
  vi.mocked(client.personalizedRows).mockRejectedValue(new Error('Model tạm lỗi'));
  await user.click(await screen.findByRole('button', { name: 'Xem DisplayPort adapter' }));
  await user.click(screen.getByRole('button', { name: 'Khám phá sản phẩm' }));
  expect(await screen.findByText(/Một số thuật toán chưa tải được/)).toBeVisible();
  expect(screen.getByRole('button', { name: 'Thử lại' })).toBeVisible();
});

it('shows only FP-Growth suggestions in the cart', async () => {
  const { user, client } = setup();
  vi.mocked(client.complements).mockResolvedValue({ runId: 'run1', products: [{ ...product, product_id: 'bestbuy:2', name: 'Audio microphone' }], methods: { 'bestbuy:2': 'fpgrowth' } });
  await user.click(await screen.findByRole('button', { name: 'Thêm vào giỏ: DisplayPort adapter' }));
  await user.click(screen.getByRole('button', { name: 'Giỏ hàng, 1 sản phẩm' }));
  expect(await screen.findByRole('heading', { name: 'Hoàn thiện lựa chọn của bạn' })).toBeVisible();
  expect(await screen.findByText('Thuật toán: FP-Growth')).toBeVisible();
  expect(screen.queryByRole('heading', { name: 'Dành riêng cho bạn' })).not.toBeInTheDocument();
});

it('shows ten recommended products with the method used for each one', async () => {
  const products = Array.from({ length: 10 }, (_, i) => ({ ...product, product_id: `recommended:${i}`, name: `Gợi ý ${i}` }));
  const methods = Object.fromEntries(products.map((p, i) => [p.product_id, i % 2 ? 'popularity' : 'als_mmr']));
  render(<Recommendations title="Dành riêng cho bạn" subtitle="" requestKey="test" load={async () => ({ runId: 'run1', products, methods })} cart={[]} open={vi.fn()} add={vi.fn()} />);
  await screen.findByRole('button', { name: 'Xem Gợi ý 9' });
  expect(document.querySelectorAll('.recommendations .product-card')).toHaveLength(10);
  expect(screen.getAllByText('Thuật toán: ALS + MMR')).toHaveLength(5);
  expect(screen.getAllByText('Thuật toán: Phổ biến')).toHaveLength(5);
});
