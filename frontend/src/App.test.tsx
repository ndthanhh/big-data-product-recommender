import { StrictMode } from 'react';
import { cleanup, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import App from './App';
import { ApiClient } from './api';
import { ShopStore } from './store';
import { EvaluationPanel, Recommendations } from './components';
import type { EvaluationReport, OnlineConversionReport, Product } from './types';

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
  vi.spyOn(client, 'evaluation').mockResolvedValue({ run_id: 'eval1', dataset_version: 'ds1', created_at: '2026-11-01T00:00:00Z', split: {}, k: 10, metrics: [{ split: 'test', model: 'als_mmr', cohort: 'all', status: 'ok', users: 10, labels: 12, hit_users: 6, hit_rate_at_10: 0.6, hit_items: 7, hit_distinct_items: 5, precision_at_10: 0.07, recall_at_10: 0.4, f1_at_10: 0.12, ndcg_at_10: 0.3, mrr_at_10: 0.35, map_at_10: 0.25, coverage: 0.2, ild: 0.5, novelty: 8.5, popularity_bias: 0.01, serendipity: 0.05, fallback_rate: 0.1 }], complements: [{ split: 'test', status: 'ok', carts: 10, hit_at_10: 0.6, carts_with_prediction: 0.8, rules: 12, baskets_fit: 20, baskets_single_item: 1 }], samples: { test: { users: 10, labels: 12 } }, timings: [] });
  vi.spyOn(client, 'conversion').mockResolvedValue({ total_views: 10, attributed_views: 7, view_attribution_rate: 0.7, total_add_to_carts: 5, attributed_add_to_carts: 4, add_to_cart_attribution_rate: 0.8, total_orders: 3, attributed_orders: 2, order_attribution_rate: 2 / 3, total_buyers: 2, attributed_buyers: 1, buyer_conversion_rate: 0.5, total_items_sold: 4, attributed_items_sold: 3, item_attribution_rate: 0.75, distinct_attributed_products: 2, total_gmv_usd: 150, attributed_gmv_usd: 120, gmv_attribution_rate: 0.8, avg_order_value_usd: 50, by_method: [{ key: 'als_mmr', views: 5, add_to_carts: 3, items_sold: 2, buyers: 1, orders: 2, gmv_usd: 80 }, { key: 'fpgrowth', views: 2, add_to_carts: 1, items_sold: 1, buyers: 1, orders: 1, gmv_usd: 40 }, { key: 'organic', views: 3, add_to_carts: 1, items_sold: 1, buyers: 1, orders: 1, gmv_usd: 30 }], by_source: [{ key: 'personalized', views: 5, add_to_carts: 3, items_sold: 2, buyers: 1, orders: 2, gmv_usd: 80 }, { key: 'complement', views: 2, add_to_carts: 1, items_sold: 1, buyers: 1, orders: 1, gmv_usd: 40 }, { key: 'organic', views: 3, add_to_carts: 1, items_sold: 1, buyers: 1, orders: 1, gmv_usd: 30 }] });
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

it('shows offline evaluation metrics and online conversion attribution without changing the serving catalog', async () => {
  const { user, client } = setup();
  await user.click(screen.getByRole('button', { name: 'Đánh giá mô hình' }));
  expect(await screen.findByRole('heading', { name: 'Bao nhiêu người & sản phẩm đã mua theo gợi ý?' })).toBeVisible();
  expect(screen.getByText('1 / 2 (50.0%)')).toBeVisible();
  expect(screen.getByText('3 / 4 (75.0%)')).toBeVisible();
  expect(screen.getByText('US$ 120.00')).toBeVisible();
  expect(await screen.findByRole('heading', { name: 'Hiệu quả dự đoán người mua & hàng bán ra' })).toBeVisible();
  expect(screen.getAllByText('40.0%').length).toBeGreaterThanOrEqual(1);
  expect(screen.getAllByText('6 / 10 (60.0%)').length).toBeGreaterThanOrEqual(1);
  expect(screen.getByText('Hit@10: 60.0%')).toBeVisible();
  expect(client.evaluation).toHaveBeenCalledTimes(1);
  expect(client.conversion).toHaveBeenCalledTimes(1);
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

it('completes an order from cart, sends recommendation attribution, and confirms its ID', async () => {
  const { user, store, client } = setup();
  await user.click(await screen.findByRole('button', { name: 'Thêm vào giỏ: DisplayPort adapter' }));
  await user.click(screen.getByRole('button', { name: 'Giỏ hàng, 1 sản phẩm' }));
  await user.click(screen.getByRole('button', { name: 'Đặt hàng' }));
  await waitFor(() => expect(client.order).toHaveBeenCalledTimes(1));
  expect(vi.mocked(client.order).mock.calls[0][0].item_attributions).toEqual([
    { product_id: product.product_id, recommendation_source: 'popular', recommendation_method: 'popularity', rec_position: 1 },
  ]);
  expect(await screen.findByText(/Đặt hàng thành công/)).toBeVisible();
  expect(screen.getByRole('button', { name: 'Giỏ hàng, 0 sản phẩm' })).toBeVisible();
  vi.mocked(client.complementsRows).mockClear();
  await user.click(screen.getByRole('button', { name: 'Khám phá sản phẩm' }));
  await waitFor(() => expect(client.complementsRows).toHaveBeenCalledWith([product.product_id], 50, 'u1', store.getSnapshot().sessionId, undefined, 'home'));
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
  await waitFor(() => expect(personalized).toHaveBeenCalledWith('u1', store.getSnapshot().sessionId, 50, undefined, 'home'));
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

it('renders online spotlight, split bars, A/B holdout test, attribution rules, and offline purchase-hit comparison charts', () => {
  const conversion: OnlineConversionReport = {
    attribution_window_hours: 24,
    total_impressions: 400, ctr: 0.25,
    total_views: 20, attributed_views: 15, view_attribution_rate: 0.75,
    total_add_to_carts: 10, attributed_add_to_carts: 8, add_to_cart_attribution_rate: 0.8,
    total_orders: 5, attributed_orders: 4, order_attribution_rate: 0.8,
    total_buyers: 4, attributed_buyers: 3, buyer_conversion_rate: 0.75,
    total_items_sold: 8, attributed_items_sold: 6, item_attribution_rate: 0.75,
    distinct_attributed_products: 5,
    total_gmv_usd: 400, attributed_gmv_usd: 300, gmv_attribution_rate: 0.75, avg_order_value_usd: 80,
    direct_orders: 4, direct_buyers: 3, direct_items_sold: 6, direct_gmv_usd: 300,
    view_through_orders: 1, view_through_buyers: 1, view_through_items_sold: 1, view_through_gmv_usd: 50,
    pure_organic_items_sold: 1, pure_organic_gmv_usd: 50,
    by_method: [
      { key: 'als_mmr', views: 10, add_to_carts: 6, items_sold: 4, buyers: 2, orders: 3, gmv_usd: 220 },
      { key: 'organic', views: 5, add_to_carts: 2, items_sold: 2, buyers: 1, orders: 1, gmv_usd: 100 },
    ],
    by_source: [],
    by_position: [{ position_bucket: '#1', impressions: 100, clicks: 40, ctr: 0.4, items_sold: 4, gmv_usd: 220 }],
    ab_test: {
      treatment: { ab_group: 'treatment', users: 100, buyers: 32, conversion_rate: 0.32, orders: 35, items_sold: 52, items_per_order: 1.49, gmv_usd: 2400, revenue_per_user: 24.0, aov_usd: 68.57, impressions: 1200, rec_clicks: 180, ctr: 0.15 },
      control: { ab_group: 'control', users: 100, buyers: 14, conversion_rate: 0.14, orders: 15, items_sold: 17, items_per_order: 1.13, gmv_usd: 900, revenue_per_user: 9.0, aov_usd: 60.0, impressions: 1000, rec_clicks: 60, ctr: 0.06 },
      conversion_lift_pct: 1.2857, revenue_per_user_lift_pct: 1.6667, aov_lift_pct: 0.1428, items_per_order_lift_pct: 0.3186, ctr_lift_pct: 1.5,
      z_score: 3.01, p_value: 0.0026, statistically_significant: true,
    },
  };
  const report: EvaluationReport = {
    run_id: 'eval_test', dataset_version: 'ds_test', created_at: '2026-12-10T17:00:00Z',
    split: {}, k: 10,
    samples: { test: { users: 100, labels: 200, purchase_users: 80, purchase_items: 120 } },
    timings: [],
    complements: [{ split: 'test', status: 'ok', carts: 50, hit_at_10: 0.82, carts_with_prediction: 0.85, mean_confidence_of_hits: 0.95, rules: 60, baskets_fit: 500, baskets_single_item: 20 }],
    metrics: [
      {
        split: 'test', model: 'popularity', cohort: 'all', status: 'ok',
        users: 100, labels: 200, hit_users: 15, hit_rate_at_10: 0.15, hit_items: 20, hit_distinct_items: 10,
        purchase_users: 80, purchase_hit_users: 10, purchase_hit_rate_at_10: 0.125,
        purchase_items: 120, purchase_hit_items: 12, purchase_item_hit_rate_at_10: 0.1, purchase_hit_distinct_items: 8,
        purchase_total_gmv_usd: 1000, purchase_hit_gmv_usd: 100, purchase_gmv_hit_rate_at_10: 0.1,
        precision_at_10: 0.02, recall_at_10: 0.05, ndcg_at_10: 0.03, mrr_at_10: 0.04, coverage: 0.02, ild: 0.98, fallback_rate: 1.0,
      },
      {
        split: 'test', model: 'als_mmr', cohort: 'all', status: 'ok',
        users: 100, labels: 200, hit_users: 45, hit_rate_at_10: 0.45, hit_items: 70, hit_distinct_items: 50,
        purchase_users: 80, purchase_hit_users: 35, purchase_hit_rate_at_10: 0.4375,
        purchase_items: 120, purchase_hit_items: 42, purchase_item_hit_rate_at_10: 0.35, purchase_hit_distinct_items: 30,
        purchase_total_gmv_usd: 1000, purchase_hit_gmv_usd: 350, purchase_gmv_hit_rate_at_10: 0.35,
        precision_at_10: 0.07, recall_at_10: 0.2, ndcg_at_10: 0.14, mrr_at_10: 0.18, coverage: 0.52, ild: 0.95, fallback_rate: 0.2,
      },
    ],
  };

  render(<EvaluationPanel report={report} loading={false} conversion={conversion} retry={vi.fn()} />);
  expect(screen.getByText('Bao nhiêu người & sản phẩm đã mua theo gợi ý?')).toBeVisible();
  expect(screen.getByText('3 / 4 (75.0%)')).toBeVisible();
  expect(screen.getByText('6 / 8 (75.0%)')).toBeVisible();
  expect(screen.getByText('Nhóm A (Mô hình cá nhân hóa) vs Nhóm B (Đối chứng — Phổ biến)')).toBeVisible();
  expect(screen.getByText('Có ý nghĩa thống kê (p = 0.0026)')).toBeVisible();
  expect(screen.getByText('+128.6%')).toBeVisible();
  expect(screen.getByText('#1')).toBeVisible();
  expect(screen.getByText('Tỷ lệ người MUA trúng gợi ý theo thuật toán')).toBeVisible();
  expect(screen.getByText('Người mua trúng gợi ý Top-10')).toBeVisible();
  expect(screen.getAllByText('3.50× vs Phổ biến')).toHaveLength(3);
  expect(screen.getByText('60 luật mua kèm')).toBeVisible();
});

it('renders legacy evaluation report gracefully when purchase_* fields are absent', () => {
  const legacyReport: EvaluationReport = {
    run_id: 'eval_legacy', dataset_version: 'ds_legacy', created_at: '2026-11-30T00:00:00Z',
    split: {}, k: 10,
    samples: { test: { users: 10, labels: 12 } },
    timings: [],
    complements: [{ split: 'test', status: 'ok', carts: 10, hit_at_10: 0.6, carts_with_prediction: 0.8, rules: 12, baskets_fit: 20, baskets_single_item: 1 }],
    metrics: [
      { split: 'test', model: 'als_mmr', cohort: 'all', status: 'ok', users: 10, labels: 12, hit_users: 6, hit_rate_at_10: 0.6, hit_items: 7, hit_distinct_items: 5, recall_at_10: 0.4, ndcg_at_10: 0.3, coverage: 0.2, ild: 0.5, fallback_rate: 0.1 },
    ],
  };
  render(<EvaluationPanel report={legacyReport} loading={false} retry={vi.fn()} />);
  expect(screen.getByText('Người dùng trúng gợi ý Top-10')).toBeVisible();
  expect(screen.getByText('Độ phủ kho hàng (Coverage)')).toBeVisible();
  expect(screen.queryByText('GMV khớp gợi ý')).not.toBeInTheDocument();
});
