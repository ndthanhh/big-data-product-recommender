import { beforeEach, describe, expect, it, vi } from 'vitest';
import { ShopStore } from './store';
import { ApiError } from './api';

const product = { product_id: 'sample:a', name: 'Camera', category_id: 'cameras', source: 'sample', attributes: {} };
beforeEach(() => sessionStorage.clear());

describe('event queue', () => {
  it('adds from a card immediately without generating click/view or duplicate add', () => {
    const store = new ShopStore(sessionStorage);
    store.add(product); store.add(product);
    expect(store.getSnapshot().cart).toHaveLength(1);
    expect(store.getSnapshot().pending.map(e => e.event_type)).toEqual(['add_to_cart']);
    expect(store.getSnapshot().selected).toBeNull();
  });

  it('persists retry payload and UUID across reload and user changes', async () => {
    const store = new ShopStore(sessionStorage);
    store.open(product);
    const original = structuredClone(store.getSnapshot().pending);
    await store.flush(async () => { throw new ApiError('Offline'); });
    store.changeUser('new-user');
    const restored = new ShopStore(sessionStorage);
    const sent: unknown[] = [];
    await restored.flush(async payload => { sent.push(payload); return { event_id: payload.event_id }; });
    expect(sent).toEqual(original);
    expect(restored.getSnapshot().pending).toHaveLength(0);
    expect(restored.getSnapshot().userId).toBe('new-user');
  });

  it('serializes overlapping flush calls and retains events added during a request', async () => {
    const store = new ShopStore(sessionStorage);
    store.add(product);
    let release!: () => void;
    const send = vi.fn(async (event) => {
      if (event.product_id === product.product_id) await new Promise<void>(r => { release = r; });
      return { event_id: event.event_id };
    });
    const first = store.flush(send);
    const second = store.flush(send);
    store.add({ ...product, product_id: 'sample:b' });
    release();
    await Promise.all([first, second]);
    expect(send).toHaveBeenCalledTimes(2);
    expect(store.getSnapshot().pending).toHaveLength(0);
  });

  it('moves permanent errors aside but continues delivering valid events', async () => {
    const store = new ShopStore(sessionStorage);
    store.open(product); store.add(product);
    await store.flush(async e => {
      if (e.event_type === 'view') throw new ApiError('Gone', 404);
      return { event_id: e.event_id };
    });
    expect(store.getSnapshot().pending).toHaveLength(0);
    expect(store.getSnapshot().failed).toHaveLength(1);
  });

  it('retries a completed order using the same order ID and clears the cart once', async () => {
    const store = new ShopStore(sessionStorage);
    store.open(product); store.add(product);
    const sent: string[] = [];
    const sendEvent = vi.fn(async e => { sent.push(e.event_type); return { event_id: e.event_id }; });
    const sendOrder = vi.fn().mockRejectedValueOnce(new ApiError('Offline')).mockImplementation(async order => ({ order_id: order.order_id, status: 'completed', product_ids: order.product_ids, created_at: new Date().toISOString() }));
    expect(await store.checkout(sendEvent, sendOrder)).toBeNull();
    const attempt = store.getSnapshot().orderAttempt;
    expect(attempt?.product_ids).toEqual([product.product_id]);
    expect(store.getSnapshot().cart).toHaveLength(1);
    const restored = new ShopStore(sessionStorage);
    expect(restored.getSnapshot().orderAttempt).toEqual(attempt);
    await restored.checkout(sendEvent, sendOrder);
    expect(sendOrder.mock.calls[1][0]).toEqual(attempt);
    expect(sent).toEqual(['view', 'add_to_cart']);
    expect(restored.getSnapshot().cart).toHaveLength(0);
    expect(restored.getSnapshot().lastOrder?.status).toBe('completed');
  });

  it('keeps the payload when API acknowledges another UUID', async () => {
    const store = new ShopStore(sessionStorage);
    store.add(product);
    const payload = store.getSnapshot().pending[0];
    await store.flush(async () => ({ event_id: 'wrong' }));
    expect(store.getSnapshot().pending).toEqual([payload]);
  });

  it('changes cart ID after clearing without changing queued payloads', () => {
    const store = new ShopStore(sessionStorage);
    store.add(product);
    const before = structuredClone(store.getSnapshot());
    store.clearCart();
    expect(store.getSnapshot().cartId).not.toBe(before.cartId);
    expect(store.getSnapshot().pending).toEqual(before.pending);
  });

  it('restores cart across reload without generating new events', async () => {
    const store = new ShopStore(sessionStorage);
    store.add(product);
    await store.flush(async e => ({ event_id: e.event_id }));
    const restored = new ShopStore(sessionStorage);
    expect(restored.getSnapshot().cart.map(p => p.product_id)).toEqual([product.product_id]);
    expect(restored.getSnapshot().sessionId).toBe(store.getSnapshot().sessionId);
    expect(restored.getSnapshot().pending).toHaveLength(0);
  });

  it('keeps pending events in memory and warns when browser storage is full', () => {
    const storage = { getItem: () => null, setItem: () => { throw new Error('Quota'); } } as unknown as Storage;
    const store = new ShopStore(storage);
    store.add(product);
    expect(store.getSnapshot().pending).toHaveLength(1);
    expect(store.getSnapshot().storageError).toBe(true);
  });

  it('remembers discovery interactions across reload but resets them for a new user', () => {
    const store = new ShopStore(sessionStorage);
    expect(store.getSnapshot().catalogVisit).toBe(0);
    store.add(product);
    expect(store.getSnapshot().catalogVisit).toBe(0);
    store.navigate('catalog');
    const restored = new ShopStore(sessionStorage);
    expect(restored.getSnapshot().interactedProductIds).toEqual([product.product_id]);
    expect(restored.getSnapshot().catalogVisit).toBe(1);
    restored.changeUser('other-user');
    expect(restored.getSnapshot().interactedProductIds).toEqual([]);
    expect(restored.getSnapshot().catalogVisit).toBe(0);
  });

  it('tracks recommendation attribution through detail view into checkout payload', async () => {
    const store = new ShopStore(sessionStorage);
    const second = { ...product, product_id: 'sample:b', name: 'Lens' };
    store.open(product, { product_id: product.product_id, recommendation_source: 'personalized', recommendation_method: 'als_mmr' });
    store.add(product);
    store.add(second, { product_id: second.product_id, recommendation_source: 'complement', recommendation_method: 'fpgrowth' });
    const sendEvent = vi.fn(async e => ({ event_id: e.event_id }));
    const sendOrder = vi.fn(async order => ({ order_id: order.order_id, status: 'completed' as const, product_ids: order.product_ids, created_at: new Date().toISOString() }));
    await store.checkout(sendEvent, sendOrder);
    expect(sendEvent.mock.calls.map(([e]) => [e.event_type, e.recommendation_source, e.recommendation_method])).toEqual([
      ['view', 'personalized', 'als_mmr'],
      ['add_to_cart', 'personalized', 'als_mmr'],
      ['add_to_cart', 'complement', 'fpgrowth'],
    ]);
    expect(sendOrder).toHaveBeenCalledTimes(1);
    expect(sendOrder.mock.calls[0][0].item_attributions).toEqual([
      { product_id: 'sample:a', recommendation_source: 'personalized', recommendation_method: 'als_mmr' },
      { product_id: 'sample:b', recommendation_source: 'complement', recommendation_method: 'fpgrowth' },
    ]);
    expect(store.getSnapshot().cartAttributions).toEqual({});
  });
});
