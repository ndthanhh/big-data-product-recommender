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
export interface EvaluationMetric { split: string; model: string; cohort: string; status: string; users?: number; labels?: number; recall_at_10?: number | null; ndcg_at_10?: number | null; ild?: number | null; coverage?: number | null; fallback_rate?: number | null }
export interface EvaluationComplement { split: string; status: string; carts: number; hit_at_10?: number | null; carts_with_prediction?: number | null; mean_confidence_of_hits?: number | null; rules: number; baskets_fit: number; baskets_single_item: number }
export interface EvaluationReport { run_id: string; dataset_version: string; created_at: string; split: Record<string, string>; k: number; metrics: EvaluationMetric[]; complements: EvaluationComplement[]; samples: Record<string, { users: number; labels: number; dropped?: Record<string, number> }>; timings: { stage: string; seconds?: number | null; status: string; config?: string }[] }
export type Page = 'catalog' | 'detail' | 'cart' | 'evaluation';
