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

export type AttributionSource = 'organic' | 'personalized' | 'substitute' | 'complement' | 'popular';
export type RecommendationMethod = 'popularity' | 'tfidf' | 'als' | 'als_mmr' | 'session' | 'fpgrowth';
export type AbGroup = 'treatment' | 'control';
export type Placement = 'home' | 'pdp' | 'cart';

export interface EventPayload {
  event_id: string;
  user_id: string;
  session_id: string;
  cart_id: string | null;
  product_id: string;
  event_type: 'view' | 'add_to_cart';
  event_at: string;
  source: 'demo';
  recommendation_source?: AttributionSource;
  recommendation_method?: RecommendationMethod | null;
  rec_request_id?: string | null;
  rec_position?: number | null;
  ab_group?: AbGroup;
}

export interface ItemAttribution {
  product_id: string;
  recommendation_source: AttributionSource;
  recommendation_method: RecommendationMethod | null;
  rec_request_id?: string | null;
  rec_position?: number | null;
}

export interface OrderRequest {
  order_id: string;
  user_id: string;
  session_id: string;
  cart_id: string;
  product_ids: string[];
  ab_group?: AbGroup;
  item_attributions?: ItemAttribution[];
}
export interface OrderResponse { order_id: string; status: 'completed'; product_ids: string[]; created_at: string }

export interface RecommendationResponse {
  run_id: string;
  rec_request_id?: string | null;
  ab_group?: AbGroup;
  placement?: Placement | null;
  items: { product_id: string; rank: number; score: number; method: string }[];
}

export interface ResolvedRecommendations {
  runId: string;
  recRequestId?: string | null;
  abGroup?: AbGroup;
  products: Product[];
  methods?: Record<string, string>;
  requestIds?: Record<string, string>;
  positions?: Record<string, number>;
  partialFailures?: number;
}
export interface EvaluationMetric {
  split: string;
  model: string;
  cohort: string;
  status: string;
  users?: number;
  labels?: number;
  precision_at_10?: number | null;
  recall_at_10?: number | null;
  f1_at_10?: number | null;
  ndcg_at_10?: number | null;
  mrr_at_10?: number | null;
  map_at_10?: number | null;
  hit_rate_at_10?: number | null;
  hit_users?: number;
  hit_items?: number;
  hit_distinct_items?: number;
  purchase_users?: number;
  purchase_hit_users?: number;
  purchase_hit_rate_at_10?: number | null;
  purchase_items?: number;
  purchase_hit_items?: number;
  purchase_item_hit_rate_at_10?: number | null;
  purchase_hit_distinct_items?: number;
  purchase_total_gmv_usd?: number | null;
  purchase_hit_gmv_usd?: number | null;
  purchase_gmv_hit_rate_at_10?: number | null;
  ild?: number | null;
  coverage?: number | null;
  novelty?: number | null;
  popularity_bias?: number | null;
  serendipity?: number | null;
  fallback_rate?: number | null;
}
export interface EvaluationComplement { split: string; status: string; carts: number; hit_at_10?: number | null; carts_with_prediction?: number | null; mean_confidence_of_hits?: number | null; rules: number; baskets_fit: number; baskets_single_item: number }
export interface EvaluationReport { run_id: string; dataset_version: string; created_at: string; split: Record<string, string>; k: number; metrics: EvaluationMetric[]; complements: EvaluationComplement[]; samples: Record<string, { users: number; labels: number; purchase_users?: number; purchase_items?: number; dropped?: Record<string, number> }>; timings: { stage: string; seconds?: number | null; status: string; config?: string }[] }
export interface ConversionBreakdownRow {
  key: string;
  views: number;
  add_to_carts: number;
  items_sold: number;
  buyers: number;
  orders: number;
  gmv_usd: number;
}
export interface PositionPerformanceRow {
  position_bucket: string;
  impressions: number;
  clicks: number;
  ctr?: number | null;
  items_sold: number;
  gmv_usd: number;
}
export interface AbGroupMetrics {
  ab_group: AbGroup;
  users: number;
  buyers: number;
  conversion_rate?: number | null;
  orders: number;
  items_sold: number;
  items_per_order?: number | null;
  gmv_usd: number;
  revenue_per_user?: number | null;
  aov_usd?: number | null;
  impressions: number;
  rec_clicks: number;
  ctr?: number | null;
}
export interface AbTestSummary {
  treatment: AbGroupMetrics;
  control: AbGroupMetrics;
  conversion_lift_pct?: number | null;
  revenue_per_user_lift_pct?: number | null;
  aov_lift_pct?: number | null;
  items_per_order_lift_pct?: number | null;
  ctr_lift_pct?: number | null;
  z_score?: number | null;
  p_value?: number | null;
  statistically_significant: boolean;
}
export interface OnlineConversionReport {
  attribution_window_hours?: number;
  total_impressions?: number;
  ctr?: number | null;
  total_views: number;
  attributed_views: number;
  view_attribution_rate?: number | null;
  total_add_to_carts: number;
  attributed_add_to_carts: number;
  add_to_cart_attribution_rate?: number | null;
  total_orders: number;
  attributed_orders: number;
  order_attribution_rate?: number | null;
  total_buyers: number;
  attributed_buyers: number;
  buyer_conversion_rate?: number | null;
  total_items_sold: number;
  attributed_items_sold: number;
  item_attribution_rate?: number | null;
  distinct_attributed_products: number;
  total_gmv_usd: number;
  attributed_gmv_usd: number;
  gmv_attribution_rate?: number | null;
  avg_order_value_usd?: number | null;
  direct_orders?: number;
  direct_buyers?: number;
  direct_items_sold?: number;
  direct_gmv_usd?: number;
  view_through_orders?: number;
  view_through_buyers?: number;
  view_through_items_sold?: number;
  view_through_gmv_usd?: number;
  pure_organic_items_sold?: number;
  pure_organic_gmv_usd?: number;
  by_method: ConversionBreakdownRow[];
  by_source: ConversionBreakdownRow[];
  by_position?: PositionPerformanceRow[];
  ab_test?: AbTestSummary | null;
}
export type Page = 'catalog' | 'detail' | 'cart' | 'evaluation';
