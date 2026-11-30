import type { EventPayload, EvaluationReport, OrderRequest, OrderResponse, Product, RecommendationResponse, ResolvedRecommendations } from './types';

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
        return { runId: response.run_id, products, methods };
      } catch (error) {
        if (!(error instanceof ApiError && error.snapshotChanged) || attempt === 1) throw error;
      }
    }
    throw new ApiError('Danh mục vừa thay đổi. Hãy tải lại gợi ý.');
  }

  personalizedRows(user: string, session?: string, limit = 10) {
    const params = new URLSearchParams({ user_id: user, limit: String(limit) });
    if (session) params.set('session_id', session);
    return this.request<RecommendationResponse>(`/recommendations/personalized?${params}`);
  }
  personalized(user: string, session?: string, limit = 10) {
    return this.resolveRecommendations(() => this.personalizedRows(user, session, limit));
  }
  popularRows(limit = 10) {
    return this.request<RecommendationResponse>(`/recommendations/popular?${new URLSearchParams({ limit: String(limit) })}`);
  }
  popular(limit = 10) {
    return this.resolveRecommendations(() => this.popularRows(limit));
  }
  randomTrainedUser() {
    return this.request<{ user_id: string; run_id: string }>('/users/random-trained');
  }
  substitutesRows(id: string, limit = 10) {
    return this.request<RecommendationResponse>(`/recommendations/substitutes?${new URLSearchParams({ product_id: id, limit: String(limit) })}`);
  }
  substitutes(id: string, limit = 10) {
    return this.resolveRecommendations(() => this.substitutesRows(id, limit));
  }
  complementsRows(ids: string[], limit = 10) {
    return this.request<RecommendationResponse>('/recommendations/complements', { method: 'POST', body: JSON.stringify({ product_ids: ids, limit }) });
  }
  complements(ids: string[], limit = 10) {
    return this.resolveRecommendations(() => this.complementsRows(ids, limit));
  }
  evaluation() {
    return this.request<EvaluationReport>('/evaluations/latest');
  }
  event = (payload: EventPayload) => this.request<{ event_id: string }>('/events', { method: 'POST', body: JSON.stringify(payload) });
  order = (payload: OrderRequest) => this.request<OrderResponse>('/orders', { method: 'POST', body: JSON.stringify(payload) });
}

export const api = new ApiClient();
