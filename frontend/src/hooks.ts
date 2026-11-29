import { useEffect, useState } from 'react';
import type { ApiClient } from './api';
import type { Product } from './types';

export function useCatalog(api: ApiClient, retry: number) {
  const [result, setResult] = useState<{ products: Product[]; loading: boolean; error: string | null }>({ products: [], loading: true, error: null });
  useEffect(() => {
    const controller = new AbortController();
    let products: Product[] = [];
    setResult({ products, loading: true, error: null });
    async function load() {
      try {
        for (let offset = 0; ; offset += 100) {
          const response = await api.catalog(offset, controller.signal);
          if (controller.signal.aborted) return;
          products = [...new Map([...products, ...response.items].map(p => [p.product_id, p])).values()];
          const done = response.items.length < 100;
          setResult({ products, loading: !done, error: null });
          if (done) break;
        }
      } catch (error) {
        if (!controller.signal.aborted) setResult({ products, loading: false, error: error instanceof Error ? error.message : 'Không tải được danh mục.' });
      }
    }
    void load();
    return () => controller.abort();
  }, [api, retry]);
  return result;
}

export function useResource<T>(key: string, load: () => Promise<T>) {
  const [result, setResult] = useState<{ key: string; value?: T; error?: string }>({ key });
  useEffect(() => {
    let active = true;
    setResult({ key });
    load().then(value => { if (active) setResult({ key, value }); })
      .catch(error => { if (active) setResult({ key, error: error instanceof Error ? error.message : 'Không tải được dữ liệu.' }); });
    return () => { active = false; };
    // The explicit key owns the request identity; unrelated UI updates never refetch.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key]);
  return result.key === key ? result : { key };
}
