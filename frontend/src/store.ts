import { ApiError } from './api';
import type { AbGroup, EventPayload, ItemAttribution, OrderRequest, OrderResponse, Page, Product } from './types';

export interface ShopState {
  userId: string;
  abOverride: AbGroup | null;
  sessionId: string;
  cartId: string;
  cart: Product[];
  cartAttributions: Record<string, ItemAttribution>;
  selected: Product | null;
  selectedAttribution: ItemAttribution | null;
  page: Page;
  useSession: boolean;
  pending: EventPayload[];
  failed: { payload: EventPayload; message: string }[];
  revision: number;
  interactedProductIds: string[];
  catalogVisit: number;
  error: string | null;
  storageError: boolean;
  orderAttempt: OrderRequest | null;
  lastOrder: OrderResponse | null;
  checkoutError: string | null;
  checkoutBusy: boolean;
}
const KEY = 'recommendation-shop-v1';
type Sender = (event: EventPayload) => Promise<{ event_id: string }>;
type OrderSender = (order: OrderRequest) => Promise<OrderResponse>;

function organicAttribution(productId: string): ItemAttribution {
  return { product_id: productId, recommendation_source: 'organic', recommendation_method: null };
}

export class ShopStore {
  private state: ShopState;
  private listeners = new Set<() => void>();
  private flight: Promise<void> | null = null;
  private orderFlight: Promise<OrderResponse | null> | null = null;

  constructor(private storage?: Storage) {
    this.state = { userId: 'u1', abOverride: null, sessionId: crypto.randomUUID(), cartId: crypto.randomUUID(), cart: [], cartAttributions: {}, selected: null, selectedAttribution: null, page: 'catalog', useSession: true, pending: [], failed: [], revision: 0, interactedProductIds: [], catalogVisit: 0, error: null, storageError: false, orderAttempt: null, lastOrder: null, checkoutError: null, checkoutBusy: false };
    try {
      const text = storage?.getItem(KEY);
      if (text) {
        const saved = JSON.parse(text) as ShopState;
        if (typeof saved.userId === 'string' && typeof saved.sessionId === 'string' && typeof saved.cartId === 'string'
          && Array.isArray(saved.cart) && Array.isArray(saved.pending) && Array.isArray(saved.failed)) {
          this.state = { ...this.state, ...saved, page: 'catalog', error: null,
            abOverride: saved.abOverride === 'treatment' || saved.abOverride === 'control' ? saved.abOverride : null,
            cartAttributions: saved.cartAttributions && typeof saved.cartAttributions === 'object' ? saved.cartAttributions : {},
            selectedAttribution: saved.selectedAttribution?.product_id ? saved.selectedAttribution : null,
            interactedProductIds: Array.isArray(saved.interactedProductIds) ? saved.interactedProductIds : [],
            catalogVisit: Number.isInteger(saved.catalogVisit) && saved.catalogVisit >= 0 ? saved.catalogVisit : 0,
            orderAttempt: saved.orderAttempt?.order_id ? saved.orderAttempt : null,
            lastOrder: saved.lastOrder?.order_id ? saved.lastOrder : null,
            checkoutError: null, checkoutBusy: false };
        }
      }
    } catch { this.state.storageError = true; }
  }
  getSnapshot = () => this.state;
  subscribe = (listener: () => void) => { this.listeners.add(listener); return () => this.listeners.delete(listener); };

  private update(patch: Partial<ShopState>) {
    this.state = { ...this.state, ...patch };
    try { this.storage?.setItem(KEY, JSON.stringify(this.state)); }
    catch { this.state = { ...this.state, storageError: true }; }
    this.listeners.forEach(listener => listener());
  }
  private event(product: Product, type: EventPayload['event_type'], attribution?: ItemAttribution): EventPayload {
    const attr = attribution && attribution.product_id === product.product_id ? attribution : organicAttribution(product.product_id);
    return {
      event_id: crypto.randomUUID(),
      user_id: this.state.userId,
      session_id: this.state.sessionId,
      cart_id: type === 'add_to_cart' ? this.state.cartId : null,
      product_id: product.product_id,
      event_type: type,
      event_at: new Date().toISOString(),
      source: 'demo',
      recommendation_source: attr.recommendation_source,
      recommendation_method: attr.recommendation_method,
      ...(attr.rec_request_id ? { rec_request_id: attr.rec_request_id } : {}),
      ...(attr.rec_position !== undefined && attr.rec_position !== null ? { rec_position: attr.rec_position } : {}),
      ...(this.state.abOverride ? { ab_group: this.state.abOverride } : {}),
    };
  }
  private interacted(id: string) {
    return this.state.interactedProductIds.includes(id) ? this.state.interactedProductIds : [...this.state.interactedProductIds, id];
  }
  open(product: Product, attribution?: ItemAttribution) {
    const resolved = attribution && attribution.product_id === product.product_id ? attribution : organicAttribution(product.product_id);
    this.update({ selected: product, selectedAttribution: resolved, page: 'detail', interactedProductIds: this.interacted(product.product_id), pending: [...this.state.pending, this.event(product, 'view', resolved)] });
  }
  add(product: Product, attribution?: ItemAttribution) {
    if (this.state.orderAttempt) return;
    if (this.state.cart.some(p => p.product_id === product.product_id)) return;
    const resolved = attribution && attribution.product_id === product.product_id
      ? attribution
      : this.state.selected?.product_id === product.product_id && this.state.selectedAttribution?.product_id === product.product_id
        ? this.state.selectedAttribution
        : organicAttribution(product.product_id);
    this.update({
      cart: [...this.state.cart, product],
      cartAttributions: { ...this.state.cartAttributions, [product.product_id]: resolved },
      lastOrder: null,
      interactedProductIds: this.interacted(product.product_id),
      pending: [...this.state.pending, this.event(product, 'add_to_cart', resolved)],
    });
  }
  remove(id: string) {
    if (!this.state.orderAttempt) {
      const nextAttributions = { ...this.state.cartAttributions };
      delete nextAttributions[id];
      this.update({ cart: this.state.cart.filter(p => p.product_id !== id), cartAttributions: nextAttributions });
    }
  }
  clearCart() { if (!this.state.orderAttempt) this.update({ cart: [], cartAttributions: {}, cartId: crypto.randomUUID() }); }
  navigate(page: Page, refreshCatalog = true) { this.update({ page, catalogVisit: page === 'catalog' && refreshCatalog ? this.state.catalogVisit + 1 : this.state.catalogVisit,
    pending: page === 'detail' && this.state.page !== 'detail' && this.state.selected ? [...this.state.pending, this.event(this.state.selected, 'view', this.state.selectedAttribution || undefined)] : this.state.pending }); }
  toggleSession(value: boolean) { this.update({ useSession: value }); }
  setAbOverride(value: AbGroup | null) { this.update({ abOverride: value }); }
  changeUser(userId: string) {
    if (this.state.orderAttempt) throw new Error('Hãy hoàn tất lượt đặt hàng đang chờ trước khi đổi user.');
    if (userId === this.state.userId) return;
    if (!userId || userId.length > 128 || userId !== userId.trim() || /[\u0000-\u001f\u007f-\u009f]/.test(userId)) throw new Error('Mã người dùng cần từ 1–128 ký tự, không có khoảng trắng ở hai đầu.');
    this.update({ userId, sessionId: crypto.randomUUID(), cartId: crypto.randomUUID(), cart: [], cartAttributions: {}, selected: null, selectedAttribution: null, page: 'catalog', interactedProductIds: [], catalogVisit: 0, lastOrder: null });
  }
  checkout(sendEvent: Sender, sendOrder: OrderSender): Promise<OrderResponse | null> {
    if (this.orderFlight) return this.orderFlight;
    if (!this.state.cart.length && !this.state.orderAttempt) return Promise.resolve(null);
    const productIds = this.state.cart.map(p => p.product_id).sort();
    const attempt: OrderRequest = this.state.orderAttempt || {
      order_id: crypto.randomUUID(),
      user_id: this.state.userId,
      session_id: this.state.sessionId,
      cart_id: this.state.cartId,
      product_ids: productIds,
      ...(this.state.abOverride ? { ab_group: this.state.abOverride } : {}),
      item_attributions: productIds.map(id => this.state.cartAttributions[id] || organicAttribution(id)),
    };
    this.update({ orderAttempt: attempt, checkoutBusy: true, checkoutError: null });
    this.orderFlight = (async () => {
      try {
        await this.flush(sendEvent);
        if (this.state.pending.length) throw new ApiError('Hãy gửi xong hành vi trong giỏ trước khi đặt hàng.');
        const result = await sendOrder(attempt);
        if (result.order_id !== attempt.order_id || result.status !== 'completed') throw new ApiError('Chưa xác nhận được đơn hàng. Hãy thử lại.');
        this.update({ cart: [], cartAttributions: {}, cartId: crypto.randomUUID(), orderAttempt: null, lastOrder: result, checkoutError: null, checkoutBusy: false, revision: this.state.revision + 1 });
        return result;
      } catch (error) {
        const retryable = !(error instanceof ApiError) || error.retryable;
        this.update({ checkoutError: error instanceof Error ? error.message : 'Không đặt được hàng.', checkoutBusy: false, orderAttempt: retryable ? attempt : null });
        return null;
      } finally { this.orderFlight = null; }
    })();
    return this.orderFlight;
  }
  flush(send: Sender): Promise<void> {
    if (this.flight) return this.flight;
    this.flight = this.deliver(send).finally(() => { this.flight = null; });
    return this.flight;
  }
  private async deliver(send: Sender) {
    let delivered = false;
    this.update({ error: null });
    try {
      while (this.state.pending.length) {
        const event = this.state.pending[0];
        try {
          const result = await send(event);
          if (result.event_id !== event.event_id) throw new ApiError('Chưa xác nhận được sự kiện. Thử gửi lại.');
          delivered = true;
          this.update({ pending: this.state.pending.filter(e => e.event_id !== event.event_id) });
        } catch (error) {
          if (!(error instanceof ApiError) || error.retryable) {
            this.update({ error: error instanceof Error ? error.message : 'Không gửi được sự kiện.' });
            break;
          }
          this.update({ pending: this.state.pending.filter(e => e.event_id !== event.event_id), failed: [...this.state.failed, { payload: event, message: error.message }].slice(-50) });
        }
      }
    } finally { if (delivered) this.update({ revision: this.state.revision + 1 }); }
  }
}
