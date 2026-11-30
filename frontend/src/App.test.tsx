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
beforeEach(() => { sessionStorage.clear(); window.scrollTo = vi.fn(); });
afterEach(cleanup);

function setup() {
  const store = new ShopStore(sessionStorage);
  const client = new ApiClient();
  vi.spyOn(client, 'catalog').mockResolvedValue({ items: [product, { ...product, product_id: 'bestbuy:2', name: 'Audio microphone', category_id: 'audio' }] });
  vi.spyOn(client, 'personalized').mockResolvedValue({ runId: 'run1', products: [] });
  vi.spyOn(client, 'substitutes').mockResolvedValue({ runId: 'run1', products: [] });
  vi.spyOn(client, 'complements').mockResolvedValue({ runId: 'run1', products: [] });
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
  expect(await screen.findByRole('heading', { name: 'Dành riêng cho bạn' })).toBeVisible();
  expect(client.personalized).toHaveBeenCalledWith('u_syn_0007', store.getSnapshot().sessionId);
  expect(client.randomTrainedUser).toHaveBeenCalledTimes(1);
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
});

it('starts with discovery cards and mixes session recommendations on the next catalog visit', async () => {
  const store = new ShopStore(sessionStorage);
  const client = new ApiClient();
  const products: Product[] = Array.from({ length: 40 }, (_, i) => ({ ...product, product_id: `bestbuy:${i}`, name: `Product ${i}` }));
  vi.spyOn(client, 'catalog').mockResolvedValue({ items: products });
  const personalized = vi.spyOn(client, 'personalized').mockResolvedValue({ runId: 'run1', products: products.slice(20, 30), methods: Object.fromEntries(products.slice(20, 30).map(p => [p.product_id, 'session'])) });
  vi.spyOn(client, 'substitutes').mockResolvedValue({ runId: 'run1', products: [] });
  vi.spyOn(client, 'complements').mockResolvedValue({ runId: 'run1', products: [] });
  vi.spyOn(client, 'event').mockImplementation(async event => ({ event_id: event.event_id }));
  const user = userEvent.setup();
  render(<StrictMode><App store={store} client={client} /></StrictMode>);
  await screen.findByText('Sản phẩm khám phá được xáo trộn cho phiên này.');
  expect(personalized).not.toHaveBeenCalled();
  expect(document.querySelectorAll('#catalog .product-card')).toHaveLength(20);
  await user.click(screen.getAllByRole('button', { name: /^Xem Product / })[0]);
  await user.click(screen.getByRole('button', { name: 'Khám phá sản phẩm' }));
  await waitFor(() => expect(personalized).toHaveBeenCalledWith('u1', store.getSnapshot().sessionId, 10));
  await screen.findByText('10 gợi ý theo phiên · 10 sản phẩm khám phá');
  const cards = [...document.querySelectorAll('#catalog .product-card')];
  expect(cards).toHaveLength(20);
  expect(cards.slice(0, 10).map(card => card.querySelector('.product-title')?.textContent)).toEqual(products.slice(20, 30).map(p => p.name));
  expect(cards.filter(card => card.querySelector('.recommendation-method')?.textContent?.startsWith('Thuật toán:'))).toHaveLength(10);
  expect(cards[0].querySelector('.recommendation-method')?.textContent).toBe('Thuật toán: Kết hợp theo phiên');
  expect(new Set(cards.map(card => card.querySelector('.product-title')?.textContent)).size).toBe(20);
  expect(screen.queryByRole('heading', { name: 'Dành riêng cho bạn' })).not.toBeInTheDocument();
  await user.click(screen.getByRole('button', { name: 'Giỏ hàng của tôi' }));
  expect(await screen.findByRole('heading', { name: 'Dành riêng cho bạn' })).toBeVisible();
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
