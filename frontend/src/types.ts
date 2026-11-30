export interface Product {
  product_id: string;
  name: string;
  category_id: string;
  source: string;
  attributes: Record<string, string>;
  image_url?: string | null;
  description?: string | null;
  brand?: string | null;
  product_url?: string | null;
  collected_at?: string;
}

export interface EventPayload {
  event_id: string;
  user_id: string;
  session_id: string;
  cart_id: string | null;
  product_id: string;
  event_type: 'view' | 'add_to_cart';
  event_at: string;
  source: 'demo';
}

export interface OrderRequest {
  order_id: string;
  user_id: string;
  session_id: string;
  cart_id: string;
  product_ids: string[];
}
export interface OrderResponse { order_id: string; status: 'completed'; product_ids: string[]; created_at: string }

export interface RecommendationResponse {
  run_id: string;
  items: { product_id: string; rank: number; score: number; method: string }[];
}

export interface ResolvedRecommendations { runId: string; products: Product[]; methods?: Record<string, string>; partialFailures?: number }
export type Page = 'catalog' | 'detail' | 'cart';
