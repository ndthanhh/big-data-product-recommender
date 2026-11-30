import { describe, expect, it, vi } from 'vitest';
import { ApiClient, ApiError } from './api';

const product = (id: string) => ({ product_id: id, name: id, category_id: 'audio', source: 'sample', attributes: {} });

describe('recommendation metadata', () => {
  it('loads the latest offline evaluation report', async () => {
    const fetcher = vi.fn(async (url: string) => new Response(JSON.stringify({ run_id: 'eval1', dataset_version: 'ds1', created_at: '2026-11-01T00:00:00Z', split: {}, k: 10, metrics: [], complements: [], samples: {}, timings: [] })));
    const result = await new ApiClient(fetcher as typeof fetch).evaluation();
    expect(result.run_id).toBe('eval1');
    expect(fetcher).toHaveBeenCalledWith('/api/v1/evaluations/latest', expect.anything());
  });
  it('loads popularity from its own endpoint', async () => {
    const fetcher = vi.fn(async (url: string) => url.includes('/products/')
      ? new Response(JSON.stringify(product('a')))
      : new Response(JSON.stringify({ run_id: 'run1', items: [{ product_id: 'a', rank: 1, score: 1, method: 'popularity' }] })));
    const result = await new ApiClient(fetcher as typeof fetch).popular();
    expect(result.methods?.a).toBe('popularity');
    expect(fetcher.mock.calls.map(([url]) => url)).toContain('/api/v1/recommendations/popular?limit=10');
  });

  it('loads candidate rows without fetching metadata for every product', async () => {
    const fetcher = vi.fn(async (_url: string) => new Response(JSON.stringify({ run_id: 'run1', items: [{ product_id: 'a', rank: 1, score: 1, method: 'als_mmr' }] })));
    const result = await new ApiClient(fetcher as typeof fetch).personalizedRows('u1', 'session1', 50);
    expect(result.items[0].method).toBe('als_mmr');
    expect(fetcher).toHaveBeenCalledTimes(1);
    expect(fetcher.mock.calls[0][0]).toBe('/api/v1/recommendations/personalized?user_id=u1&limit=50&session_id=session1');
  });
  it('fetches metadata concurrently, preserving ranking and caching by run', async () => {
    const started: string[] = [];
    const resolve: Array<() => void> = [];
    const fetcher = vi.fn(async (url: string, options?: RequestInit) => {
      started.push(url);
      await new Promise<void>(r => resolve.push(r));
      expect(new Headers(options?.headers).get('X-Expected-Run-ID')).toBe('run1');
      return new Response(JSON.stringify(product(url.split('/').pop()!)));
    });
    const api = new ApiClient(fetcher as typeof fetch);
    const response = { run_id: 'run1', items: [{ product_id: 'a', rank: 1, score: 2, method: 'als' }, { product_id: 'b', rank: 2, score: 1, method: 'popularity' }] };
    const request = api.resolveRecommendations(async () => response);
    await vi.waitFor(() => expect(started).toHaveLength(2));
    resolve.forEach(r => r());
    expect((await request).products.map(p => p.product_id)).toEqual(['a', 'b']);
    expect((await api.resolveRecommendations(async () => response)).methods).toEqual({ a: 'als', b: 'popularity' });
    await api.resolveRecommendations(async () => response);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it('requests ten recommendations for each recommendation section', async () => {
    const fetcher = vi.fn(async (url: string) => url.includes('/products/')
      ? new Response(JSON.stringify(product('a')))
      : new Response(JSON.stringify({ run_id: 'run1', items: [{ product_id: 'a', rank: 1, score: 1, method: 'tfidf' }] })));
    const api = new ApiClient(fetcher as typeof fetch);
    await api.personalized('u1');
    await api.substitutes('a');
    await api.complements(['a']);
    const calls = fetcher.mock.calls.map(([url]) => url);
    expect(calls).toContain('/api/v1/recommendations/personalized?user_id=u1&limit=10');
    expect(calls).toContain('/api/v1/recommendations/substitutes?product_id=a&limit=10');
    expect(fetcher).toHaveBeenCalledWith('/api/v1/recommendations/complements', expect.objectContaining({ body: JSON.stringify({ product_ids: ['a'], limit: 10 }) }));
  });

  it('reloads the complete group once when the serving run changes', async () => {
    const fetcher = vi.fn(async (_url: string, options?: RequestInit) => {
      const run = new Headers(options?.headers).get('X-Expected-Run-ID');
      return run === 'old'
        ? new Response(JSON.stringify({ detail: { message: 'Changed' } }), { status: 503, headers: { 'X-Active-Run-ID': 'new' } })
        : new Response(JSON.stringify(product('b')));
    });
    const api = new ApiClient(fetcher as typeof fetch);
    let count = 0;
    const result = await api.resolveRecommendations(async () => ({ run_id: ++count === 1 ? 'old' : 'new', items: [{ product_id: 'b', rank: 1, score: 1, method: 'als' }] }));
    expect(count).toBe(2);
    expect(result.runId).toBe('new');
    expect(result.products[0].product_id).toBe('b');
  });

  it('marks permanent validation errors as non-retryable', async () => {
    const api = new ApiClient(vi.fn(async () => new Response(JSON.stringify({ detail: { message: 'Invalid' } }), { status: 422 })) as typeof fetch);
    await expect(api.request('/events')).rejects.toMatchObject({ retryable: false, status: 422 });
    expect(new ApiError('Network')).toMatchObject({ retryable: true });
  });
});
