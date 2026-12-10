import type { AbGroup, EventPayload, EvaluationReport, OnlineConversionReport, OrderRequest, OrderResponse, Placement, Product, RecommendationResponse, ResolvedRecommendations } from './types';

export class ApiError extends Error {
  constructor(message: string, public status = 0, public snapshotChanged = false) { super(message); }
  get retryable() { return !this.status || this.status >= 500 || [408, 429].includes(this.status); }
}

export class ApiClient {
  private metadata = new Map<string, Promise<Product>>();
  constructor(private fetcher: typeof fetch = (...args) => fetch(...args)) {}

  async request<T>(path: string, options: RequestInit = {}): Promise<T> {
    let response: Response;
    try {
      response = await this.fetcher(`/api/v1${path}`, {
        ...options,
        headers: { 'Content-Type': 'application/json', ...options.headers },
        signal: options.signal || AbortSignal.timeout(10000),
      });
    } catch (error) {
      if (options.signal?.aborted) throw error;
      throw new ApiError('Không kết nối được máy chủ. Bạn có thể thử lại.');
    }
    let body;
    try { body = await response.json(); }
    catch { throw new ApiError('Máy chủ trả về dữ liệu không hợp lệ.', response.status >= 400 ? response.status : 0); }
    if (!response.ok) throw new ApiError(body.detail?.message || 'Không thể tải dữ liệu. Vui lòng thử lại.', response.status, response.headers.has('X-Active-Run-ID'));
    return body as T;
  }

  catalog(offset: number, signal?: AbortSignal) {
    return this.request<{ items: Product[] }>(`/products?limit=100&offset=${offset}`, { signal });
  }

  product(id: string, runId?: string): Promise<Product> {
    if (!runId) return this.request(`/products/${encodeURIComponent(id)}`);
    const key = `${runId}|${id}`;
    const cached = this.metadata.get(key);
    if (cached) return cached;
    const request = this.request<Product>(`/products/${encodeURIComponent(id)}`, { headers: { 'X-Expected-Run-ID': runId } })
      .catch(error => { this.metadata.delete(key); throw error; });
    if (this.metadata.size >= 500) this.metadata.delete(this.metadata.keys().next().value!);
    this.metadata.set(key, request);
    return request;
  }

  async resolveRecommendations(load: () => Promise<RecommendationResponse>): Promise<ResolvedRecommendations> {
    for (let attempt = 0; attempt < 2; attempt++) {
      const response = await load();
      try {
        const products = await Promise.all(response.items.map(row => this.product(row.product_id, response.run_id)));
        const methods = Object.fromEntries(response.items.map(row => [row.product_id, row.method]));
        const positions = Object.fromEntries(response.items.map(row => [row.product_id, row.rank]));
        const requestIds = response.rec_request_id
          ? Object.fromEntries(response.items.map(row => [row.product_id, response.rec_request_id!]))
          : undefined;
        return {
          runId: response.run_id,
          recRequestId: response.rec_request_id ?? null,
          abGroup: response.ab_group,
          products,
          methods,
          requestIds,
          positions,
        };
      } catch (error) {
        if (!(error instanceof ApiError && error.snapshotChanged) || attempt === 1) throw error;
      }
    }
    throw new ApiError('Danh mục vừa thay đổi. Hãy tải lại gợi ý.');
  }

  personalizedRows(user: string, session?: string, limit = 10, abGroup?: AbGroup | null, placement: Placement = 'home') {
    const params = new URLSearchParams({ user_id: user, limit: String(limit) });
    if (session) params.set('session_id', session);
    if (placement !== 'home') params.set('placement', placement);
    if (abGroup) params.set('ab_group', abGroup);
    return this.request<RecommendationResponse>(`/recommendations/personalized?${params}`);
  }
  personalized(user: string, session?: string, limit = 10, abGroup?: AbGroup | null, placement: Placement = 'home') {
    return this.resolveRecommendations(() => this.personalizedRows(user, session, limit, abGroup, placement));
  }
  popularRows(limit = 10, user?: string, session?: string, abGroup?: AbGroup | null, placement: Placement = 'home') {
    const params = new URLSearchParams({ limit: String(limit) });
    if (user) params.set('user_id', user);
    if (session) params.set('session_id', session);
    if (placement !== 'home') params.set('placement', placement);
    if (abGroup) params.set('ab_group', abGroup);
    return this.request<RecommendationResponse>(`/recommendations/popular?${params}`);
  }
  popular(limit = 10, user?: string, session?: string, abGroup?: AbGroup | null, placement: Placement = 'home') {
    return this.resolveRecommendations(() => this.popularRows(limit, user, session, abGroup, placement));
  }
  randomTrainedUser() {
    return this.request<{ user_id: string; run_id: string }>('/users/random-trained');
  }
  substitutesRows(id: string, limit = 10, user?: string, session?: string, abGroup?: AbGroup | null, placement: Placement = 'pdp') {
    const params = new URLSearchParams({ product_id: id, limit: String(limit) });
    if (user) params.set('user_id', user);
    if (session) params.set('session_id', session);
    if (placement !== 'pdp') params.set('placement', placement);
    if (abGroup) params.set('ab_group', abGroup);
    return this.request<RecommendationResponse>(`/recommendations/substitutes?${params}`);
  }
  substitutes(id: string, limit = 10, user?: string, session?: string, abGroup?: AbGroup | null, placement: Placement = 'pdp') {
    return this.resolveRecommendations(() => this.substitutesRows(id, limit, user, session, abGroup, placement));
  }
  complementsRows(ids: string[], limit = 10, user?: string, session?: string, abGroup?: AbGroup | null, placement: Placement = 'cart') {
    const body: Record<string, unknown> = { product_ids: ids, limit };
    if (user) body.user_id = user;
    if (session) body.session_id = session;
    if (abGroup) body.ab_group = abGroup;
    if (placement !== 'cart') body.placement = placement;
    return this.request<RecommendationResponse>('/recommendations/complements', { method: 'POST', body: JSON.stringify(body) });
  }
  complements(ids: string[], limit = 10, user?: string, session?: string, abGroup?: AbGroup | null, placement: Placement = 'cart') {
    return this.resolveRecommendations(() => this.complementsRows(ids, limit, user, session, abGroup, placement));
  }
  evaluation() {
    return this.request<EvaluationReport>('/evaluations/latest');
  }
  conversion() {
    return this.request<OnlineConversionReport>('/evaluations/conversion');
  }
  event = (payload: EventPayload) => this.request<{ event_id: string }>('/events', { method: 'POST', body: JSON.stringify(payload) });
  order = (payload: OrderRequest) => this.request<OrderResponse>('/orders', { method: 'POST', body: JSON.stringify(payload) });
}

export const api = new ApiClient();
