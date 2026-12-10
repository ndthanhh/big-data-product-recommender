import { useState } from 'react';
import { ArrowRight, Check, ImageOff, Plus, RefreshCw, Shuffle, Sparkles } from 'lucide-react';
import type {
  AttributionSource,
  EvaluationMetric,
  EvaluationReport,
  ItemAttribution,
  OnlineConversionReport,
  Product,
  RecommendationMethod,
  ResolvedRecommendations,
} from './types';
import { categoryName, priceLabel } from './presentation';
import { useResource } from './hooks';

export function ProductImage({ product, eager = false }: { product: Product; eager?: boolean }) {
  const [failed, setFailed] = useState(false);
  return <div className="product-image">{product.image_url && !failed
    ? <img src={product.image_url} alt={product.name} loading={eager ? 'eager' : 'lazy'} decoding="async" onError={() => setFailed(true)} />
    : <div className="image-fallback"><ImageOff size={30} strokeWidth={1.3} /><span>Chưa có ảnh</span></div>}</div>;
}

const methodNames: Record<string, string> = {
  als: 'ALS', als_mmr: 'ALS + MMR', tfidf: 'TF-IDF', fpgrowth: 'FP-Growth',
  popularity: 'Phổ biến', session: 'Kết hợp theo phiên', organic: 'Tự khám phá (Organic)',
};
const validMethods = new Set<RecommendationMethod>(['popularity', 'tfidf', 'als', 'als_mmr', 'session', 'fpgrowth']);

export function buildAttribution(
  productId: string,
  recommendationMethod?: string,
  surface?: 'catalog' | 'substitute' | 'complement',
  recRequestId?: string | null,
  recPosition?: number | null,
): ItemAttribution {
  if (recommendationMethod === undefined) {
    return { product_id: productId, recommendation_source: 'organic', recommendation_method: null };
  }
  const trace = {
    ...(recRequestId ? { rec_request_id: recRequestId } : {}),
    ...(recPosition !== undefined && recPosition !== null ? { rec_position: recPosition } : {}),
  };
  const method = validMethods.has(recommendationMethod as RecommendationMethod)
    ? (recommendationMethod as RecommendationMethod)
    : null;
  if (surface === 'substitute') {
    return { product_id: productId, recommendation_source: 'substitute', recommendation_method: method || 'tfidf', ...trace };
  }
  if (surface === 'complement') {
    return { product_id: productId, recommendation_source: 'complement', recommendation_method: method || 'fpgrowth', ...trace };
  }
  if (!method) {
    return { product_id: productId, recommendation_source: 'organic', recommendation_method: null };
  }
  const source: AttributionSource = method === 'popularity'
    ? 'popular'
    : method === 'fpgrowth'
      ? 'complement'
      : method === 'tfidf'
        ? 'substitute'
        : 'personalized';
  return { product_id: productId, recommendation_source: source, recommendation_method: method, ...trace };
}

interface CardProps {
  product: Product;
  inCart: boolean;
  open: (p: Product, attribution?: ItemAttribution) => void;
  add: (p: Product, attribution?: ItemAttribution) => void;
  eager?: boolean;
  recommendationMethod?: string;
  recommendationSurface?: 'catalog' | 'substitute' | 'complement';
  recRequestId?: string | null;
  recPosition?: number | null;
  catalogSource?: 'random' | 'catalog';
}
export function ProductCard({ product, inCart, open, add, eager, recommendationMethod, recommendationSurface = 'catalog', recRequestId, recPosition, catalogSource = 'catalog' }: CardProps) {
  const attribution = buildAttribution(product.product_id, recommendationMethod, recommendationSurface, recRequestId, recPosition);
  const sourceLine = recommendationMethod !== undefined
    ? `Thuật toán: ${methodNames[recommendationMethod] || recommendationMethod || 'Chưa rõ'}`
    : `Nguồn: ${catalogSource === 'random' ? 'Khám phá ngẫu nhiên' : 'Danh mục sản phẩm'}`;
  return <article className="product-card" data-method={recommendationMethod || catalogSource}>
    <button className="image-button" onClick={() => open(product, attribution)} aria-label={`Xem ${product.name}`}><ProductImage product={product} eager={eager} /></button>
    <div className="card-body"><span className="product-category">{categoryName(product.category_id)}</span>
      <button className="product-title" onClick={() => open(product, attribution)} title={product.name}>{product.name}</button>
      <span className="recommendation-method">{recommendationMethod !== undefined ? <Sparkles size={12} aria-hidden="true" /> : <Shuffle size={12} aria-hidden="true" />}{sourceLine}</span>
      <div className={`product-price ${priceLabel(product) === 'Chưa có giá' ? 'unknown' : ''}`}>{priceLabel(product)}</div>
      <button className={`add-button ${inCart ? 'added' : ''}`} disabled={inCart} onClick={() => add(product, attribution)} aria-label={`${inCart ? 'Đã trong giỏ' : 'Thêm vào giỏ'}: ${product.name}`}>
        {inCart ? <Check size={16} /> : <Plus size={16} />}{inCart ? 'Đã trong giỏ' : 'Thêm vào giỏ'}
      </button>
    </div>
  </article>;
}

export function Skeletons({ count = 4 }: { count?: number }) {
  return <div className="product-grid" aria-label="Đang tải sản phẩm" aria-busy="true">{Array.from({ length: count }, (_, i) => <div className="product-card skeleton-card" key={i}><div className="skeleton skeleton-image" /><div className="skeleton skeleton-line" /><div className="skeleton skeleton-line short" /><div className="skeleton skeleton-line" /></div>)}</div>;
}

export function ErrorNotice({ message, retry }: { message: string; retry?: () => void }) {
  return <div className="error-notice" role="alert"><span>{message}</span>{retry && <button onClick={retry}><RefreshCw size={15} />Thử lại</button>}</div>;
}

export function Recommendations({ title, subtitle, requestKey, load, cart, open, add, surface }: {
  title: string; subtitle: string; requestKey: string; load: () => Promise<ResolvedRecommendations>; cart: Product[];
  open: (p: Product, attribution?: ItemAttribution) => void; add: (p: Product, attribution?: ItemAttribution) => void;
  surface?: 'substitute' | 'complement';
}) {
  const [retry, setRetry] = useState(0);
  const response = useResource(`${requestKey}|${retry}`, load);
  return <section className="recommendations"><div className="section-heading"><div><div className="eyebrow"><Sparkles size={14} />GỢI Ý THÔNG MINH</div><h2>{title}</h2><p>{subtitle}</p></div><ArrowRight className="section-arrow" size={25} /></div>
    {response.error ? <ErrorNotice message={response.error} retry={() => setRetry(r => r + 1)} />
      : !response.value ? <Skeletons />
      : !response.value.products.length ? <div className="empty-inline">Chưa có gợi ý phù hợp trong ngữ cảnh này.</div>
      : <div className="product-grid">{response.value.products.map((product, index) => <ProductCard key={product.product_id} product={product} recommendationMethod={response.value?.methods?.[product.product_id] || ''} recommendationSurface={surface} recRequestId={response.value?.requestIds?.[product.product_id] ?? response.value?.recRequestId ?? null} recPosition={response.value?.positions?.[product.product_id] ?? (index + 1)} inCart={cart.some(p => p.product_id === product.product_id)} open={open} add={add} />)}</div>}
  </section>;
}

function metricValue(value: number | null | undefined, percent = false, digits = 4) {
  if (value === null || value === undefined) return '—';
  return percent ? `${(value * 100).toFixed(1)}%` : value.toFixed(digits);
}

function metricLabel(model: string) {
  return ({ popularity: 'Popularity', tfidf: 'TF-IDF', als: 'ALS', als_mmr: 'ALS + MMR' } as Record<string, string>)[model] || model;
}

function hitRatio(hits: number | undefined, total: number | undefined, rate?: number | null) {
  if (hits === undefined || total === undefined) return '—';
  const suffix = rate !== null && rate !== undefined ? ` (${(rate * 100).toFixed(1)}%)` : '';
  return `${hits.toLocaleString('vi-VN')} / ${total.toLocaleString('vi-VN')}${suffix}`;
}

function usd(amount: number | null | undefined) {
  if (amount === null || amount === undefined) return '—';
  return `US$ ${amount.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}

function pctText(value: number | null | undefined, digits = 1) {
  if (value === null || value === undefined) return '—';
  return `${(value * 100).toFixed(digits)}%`;
}

function signedLift(liftPct: number | null | undefined) {
  if (liftPct === null || liftPct === undefined || !Number.isFinite(liftPct)) return '—';
  const pct = liftPct * 100;
  return `${pct >= 0 ? '+' : ''}${pct.toFixed(1)}%`;
}

function pValueLabel(pValue: number | null | undefined, significant: boolean) {
  if (pValue === null || pValue === undefined) return 'Đang thu thập mẫu đối chứng';
  const text = pValue < 0.001 ? '< 0.001' : pValue.toFixed(4);
  return significant ? `Có ý nghĩa thống kê (p = ${text})` : `Chưa đạt ngưỡng p < 0.05 (p = ${text})`;
}

function formatLift(value: number | null | undefined, base: number | null | undefined) {
  if (value === null || value === undefined || base === null || base === undefined || base <= 0) {
    return null;
  }
  const ratio = value / base;
  if (!Number.isFinite(ratio) || ratio < 1.05) return null;
  return `${ratio.toFixed(ratio >= 10 ? 1 : 2)}× vs Phổ biến`;
}

const cohortNames: Record<string, string> = {
  all: 'Tất cả người dùng',
  with_history: 'Có lịch sử tương tác',
  new_user: 'Người dùng mới (Cold-start)',
};

function SplitRatioBar({
  label,
  attributed,
  total,
  rate,
  valueText,
}: {
  label: string;
  attributed: number;
  total: number;
  rate?: number | null;
  valueText: string;
}) {
  const pct = total > 0 && rate !== null && rate !== undefined ? Math.min(100, Math.max(0, rate * 100)) : 0;
  const organic = Math.max(0, total - attributed);
  return (
    <div className="split-bar-item">
      <div className="split-bar-head">
        <strong>{label}</strong>
        <span>{valueText} · <b>{pct.toFixed(1)}% từ gợi ý</b></span>
      </div>
      <div className="split-bar-track" role="img" aria-label={`${label}: ${pct.toFixed(1)}% từ gợi ý`}>
        <div className="split-bar-fill" style={{ width: `${pct}%` }} />
      </div>
      <div className="split-bar-legend">
        <span><i className="dot dot-rec" />Từ gợi ý: {attributed.toLocaleString('vi-VN')}</span>
        <span><i className="dot dot-org" />Tự tìm (Organic): {organic.toLocaleString('vi-VN')}</span>
      </div>
    </div>
  );
}

export function EvaluationPanel({
  report,
  loading,
  error,
  conversion,
  conversionLoading = false,
  conversionError,
  retry,
}: {
  report?: EvaluationReport;
  loading: boolean;
  error?: string;
  conversion?: OnlineConversionReport;
  conversionLoading?: boolean;
  conversionError?: string;
  retry: () => void;
}) {
  const [cohort, setCohort] = useState<'all' | 'with_history' | 'new_user'>('all');
  const testMetrics = report ? report.metrics.filter(metric => metric.split === 'test' && metric.cohort === cohort) : [];
  const fp = report ? report.complements.find(row => row.split === 'test') : undefined;
  const labels = report?.samples.test;
  const hasActivity = !!conversion && (conversion.total_views > 0 || conversion.total_add_to_carts > 0 || conversion.total_orders > 0);
  const maxMethodItems = conversion
    ? Math.max(1, ...conversion.by_method.map(r => (conversion.total_items_sold > 0 ? r.items_sold : r.views)))
    : 1;

  const hasPurchaseMetrics = testMetrics.some(m => (m.purchase_users ?? 0) > 0);
  const baseline = testMetrics.find(m => m.model === 'popularity');
  const bestModel = testMetrics.find(m => m.model === 'als_mmr') || testMetrics.find(m => m.model === 'als') || testMetrics[0];
  const bestBuyerRate = hasPurchaseMetrics ? bestModel?.purchase_hit_rate_at_10 : bestModel?.hit_rate_at_10;
  const baseBuyerRate = hasPurchaseMetrics ? baseline?.purchase_hit_rate_at_10 : baseline?.hit_rate_at_10;
  const bestBuyersHit = hasPurchaseMetrics ? bestModel?.purchase_hit_users : bestModel?.hit_users;
  const bestBuyersTotal = hasPurchaseMetrics ? bestModel?.purchase_users : bestModel?.users;
  const bestItemsHit = hasPurchaseMetrics ? bestModel?.purchase_hit_items : bestModel?.hit_items;
  const bestItemsTotal = hasPurchaseMetrics ? bestModel?.purchase_items : bestModel?.labels;
  const bestItemsRate = hasPurchaseMetrics ? bestModel?.purchase_item_hit_rate_at_10 : undefined;
  const baseItemsRate = hasPurchaseMetrics ? baseline?.purchase_item_hit_rate_at_10 : undefined;
  const maxBuyerRate = Math.max(
    0.01,
    ...testMetrics.map(m => (hasPurchaseMetrics ? m.purchase_hit_rate_at_10 : m.hit_rate_at_10) || 0),
  );

  const abTest = conversion?.ab_test;
  const hasAbUsers = !!abTest && (abTest.treatment.users > 0 || abTest.control.users > 0);
  const directItems = conversion?.direct_items_sold ?? conversion?.attributed_items_sold ?? 0;
  const vtItems = conversion?.view_through_items_sold ?? 0;
  const pureOrgItems = conversion?.pure_organic_items_sold ?? Math.max(0, (conversion?.total_items_sold ?? 0) - directItems - vtItems);
  const totalAttrItems = Math.max(1, directItems + vtItems + pureOrgItems);

  const conversionBlock = (conversion || conversionLoading || conversionError) && (
    <div className="conversion-section">
      <div className="section-heading">
        <div>
          <div className="eyebrow"><Sparkles size={14} />THEO DÕI MUA HÀNG THỰC TẾ &amp; A/B HOLDOUT (ONLINE)</div>
          <h2>Bao nhiêu người &amp; sản phẩm đã mua theo gợi ý?</h2>
          <p>Truy vết đầy đủ từ lúc hiển thị (<code>rec_request_id</code> + vị trí) qua giỏ hàng đến đơn đặt hàng trên PostgreSQL.</p>
        </div>
      </div>
      {conversionLoading && !conversion ? <Skeletons count={4} />
        : conversionError ? <ErrorNotice message={conversionError} retry={retry} />
        : conversion && <>
          <div className="evaluation-stats conversion-hero-grid">
            <div className="hero-stat-card">
              <span>Người mua hàng theo gợi ý</span>
              <strong>{hitRatio(conversion.attributed_buyers, conversion.total_buyers, conversion.buyer_conversion_rate)}</strong>
              <small>Số người đặt đơn có ít nhất 1 món bấm từ khối gợi ý · {conversion.attributed_orders.toLocaleString('vi-VN')} / {conversion.total_orders.toLocaleString('vi-VN')} đơn hàng ({pctText(conversion.order_attribution_rate)})</small>
            </div>
            <div className="hero-stat-card">
              <span>Sản phẩm được mua từ gợi ý</span>
              <strong>{hitRatio(conversion.attributed_items_sold, conversion.total_items_sold, conversion.item_attribution_rate)}</strong>
              <small>{conversion.distinct_attributed_products.toLocaleString('vi-VN')} mã sản phẩm khác nhau · {conversion.attributed_add_to_carts.toLocaleString('vi-VN')} / {conversion.total_add_to_carts.toLocaleString('vi-VN')} lượt thêm giỏ ({pctText(conversion.add_to_cart_attribution_rate)})</small>
            </div>
            <div className="hero-stat-card">
              <span>Doanh thu phát sinh từ gợi ý (GMV)</span>
              <strong>{usd(conversion.attributed_gmv_usd)}</strong>
              <small>{pctText(conversion.gmv_attribution_rate)} trên tổng {usd(conversion.total_gmv_usd)} · {(conversion.total_impressions ?? 0) > 0 ? `CTR ${pctText(conversion.ctr)} (${conversion.attributed_views.toLocaleString('vi-VN')}/${(conversion.total_impressions ?? 0).toLocaleString('vi-VN')} imp)` : `AOV ${usd(conversion.avg_order_value_usd)}`}</small>
            </div>
          </div>

          {hasAbUsers && abTest && (
            <div className="ab-test-card">
              <div className="ab-test-head">
                <div>
                  <div className="eyebrow"><Sparkles size={13} />NHÓM ĐỐI CHỨNG TRỰC TUYẾN (A/B HOLDOUT TEST)</div>
                  <h3>Nhóm A (Mô hình cá nhân hóa) vs Nhóm B (Đối chứng — Phổ biến)</h3>
                </div>
                <span className={`sig-badge ${abTest.statistically_significant ? 'sig' : ''}`}>
                  {pValueLabel(abTest.p_value, abTest.statistically_significant)}
                </span>
              </div>
              <div className="evaluation-stats ab-lift-grid">
                <div>
                  <span>Tăng trưởng chuyển đổi (CR Lift)</span>
                  <strong>{signedLift(abTest.conversion_lift_pct)}</strong>
                  <small>{pctText(abTest.treatment.conversion_rate)} vs {pctText(abTest.control.conversion_rate)} ({abTest.treatment.buyers}/{abTest.treatment.users} vs {abTest.control.buyers}/{abTest.control.users})</small>
                </div>
                <div>
                  <span>Doanh thu / người dùng (RPU Lift)</span>
                  <strong>{signedLift(abTest.revenue_per_user_lift_pct)}</strong>
                  <small>{usd(abTest.treatment.revenue_per_user)} vs {usd(abTest.control.revenue_per_user)}</small>
                </div>
                <div>
                  <span>Giá trị đơn trung bình (AOV)</span>
                  <strong>{signedLift(abTest.aov_lift_pct)}</strong>
                  <small>{usd(abTest.treatment.aov_usd)} vs {usd(abTest.control.aov_usd)}</small>
                </div>
                <div>
                  <span>Số sản phẩm / đơn hàng</span>
                  <strong>{signedLift(abTest.items_per_order_lift_pct)}</strong>
                  <small>{abTest.treatment.items_per_order?.toFixed(2) ?? '—'} vs {abTest.control.items_per_order?.toFixed(2) ?? '—'} món/đơn</small>
                </div>
              </div>
              <div className="evaluation-table-wrap">
                <table className="evaluation-table ab-table">
                  <thead>
                    <tr>
                      <th>Nhóm thử nghiệm</th>
                      <th>Người dùng</th>
                      <th>Người mua</th>
                      <th>Tỷ lệ chuyển đổi</th>
                      <th>Đơn hàng</th>
                      <th>SP / đơn</th>
                      <th>AOV</th>
                      <th>Doanh thu / user</th>
                      <th>Tổng GMV</th>
                      <th>CTR gợi ý</th>
                    </tr>
                  </thead>
                  <tbody>
                    {[
                      { label: 'Nhóm A · Treatment (ALS+MMR + Session + FP)', data: abTest.treatment, cls: 'treatment-row' },
                      { label: 'Nhóm B · Control (Đối chứng — Phổ biến)', data: abTest.control, cls: '' },
                    ].map(({ label, data, cls }) => (
                      <tr key={data.ab_group} className={cls}>
                        <th>{label}</th>
                        <td>{data.users.toLocaleString('vi-VN')}</td>
                        <td>{data.buyers.toLocaleString('vi-VN')}</td>
                        <td><b>{pctText(data.conversion_rate)}</b></td>
                        <td>{data.orders.toLocaleString('vi-VN')}</td>
                        <td>{data.items_per_order?.toFixed(2) ?? '—'}</td>
                        <td>{usd(data.aov_usd)}</td>
                        <td><b>{usd(data.revenue_per_user)}</b></td>
                        <td>{usd(data.gmv_usd)}</td>
                        <td>{pctText(data.ctr)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}

          {hasActivity && (
            <div className="split-bars-card">
              <div className="split-bars-header">
                <strong>Quy tắc quy kết {conversion.attribution_window_hours ?? 24}h: Direct (Chính) vs View-through vs Tự tìm kiếm</strong>
                <div className="funnel-chips">
                  <span>Hiển thị (Impression): <b>{(conversion.total_impressions ?? 0).toLocaleString('vi-VN')}</b></span>
                  <span>CTR gợi ý: <b>{pctText(conversion.ctr)}</b></span>
                  <span>Direct 24h: <b>{directItems.toLocaleString('vi-VN')}</b> món ({usd(conversion.direct_gmv_usd ?? conversion.attributed_gmv_usd)})</span>
                  <span>View-through 24h: <b>{vtItems.toLocaleString('vi-VN')}</b> món ({usd(conversion.view_through_gmv_usd ?? 0)})</span>
                </div>
              </div>
              <div className="attr-stack-track" role="img" aria-label="Phân bổ Direct, View-through và Organic">
                <div className="attr-seg direct" style={{ width: `${(directItems / totalAttrItems) * 100}%` }} />
                <div className="attr-seg view-through" style={{ width: `${(vtItems / totalAttrItems) * 100}%` }} />
                <div className="attr-seg organic" style={{ width: `${(pureOrgItems / totalAttrItems) * 100}%` }} />
              </div>
              <div className="split-bar-legend compact-legend">
                <span><i className="dot dot-rec" />Direct 24h (bấm gợi ý → mua): {directItems} món ({usd(conversion.direct_gmv_usd ?? conversion.attributed_gmv_usd)})</span>
                <span><i className="dot dot-vt" />View-through 24h (thấy gợi ý rồi tự mua): {vtItems} món ({usd(conversion.view_through_gmv_usd ?? 0)})</span>
                <span><i className="dot dot-org" />Thuần tự tìm (Organic): {pureOrgItems} món ({usd(conversion.pure_organic_gmv_usd ?? Math.max(0, conversion.total_gmv_usd - conversion.attributed_gmv_usd))})</span>
              </div>
              <div className="split-bars-grid">
                <SplitRatioBar
                  label="Người mua theo gợi ý"
                  attributed={conversion.attributed_buyers}
                  total={conversion.total_buyers}
                  rate={conversion.buyer_conversion_rate}
                  valueText={`${conversion.attributed_buyers.toLocaleString('vi-VN')} / ${conversion.total_buyers.toLocaleString('vi-VN')} người`}
                />
                <SplitRatioBar
                  label="Sản phẩm bán ra từ gợi ý"
                  attributed={conversion.attributed_items_sold}
                  total={conversion.total_items_sold}
                  rate={conversion.item_attribution_rate}
                  valueText={`${conversion.attributed_items_sold.toLocaleString('vi-VN')} / ${conversion.total_items_sold.toLocaleString('vi-VN')} món`}
                />
                <SplitRatioBar
                  label="Doanh thu từ gợi ý (GMV)"
                  attributed={Math.round(conversion.attributed_gmv_usd)}
                  total={Math.round(conversion.total_gmv_usd)}
                  rate={conversion.gmv_attribution_rate}
                  valueText={`${usd(conversion.attributed_gmv_usd)} / ${usd(conversion.total_gmv_usd)}`}
                />
              </div>
            </div>
          )}

          {hasActivity && conversion.by_method.length > 0 ? (
            <div className="online-tables-grid">
              <div className="evaluation-table-wrap">
                <table className="evaluation-table">
                  <thead>
                    <tr>
                      <th>Nguồn / Thuật toán</th>
                      <th>Đóng góp bán ra</th>
                      <th>Lượt xem</th>
                      <th>Thêm giỏ</th>
                      <th>Sản phẩm mua</th>
                      <th>Người mua</th>
                      <th>Đơn hàng</th>
                      <th>Doanh thu (USD)</th>
                    </tr>
                  </thead>
                  <tbody>
                    {conversion.by_method.map(row => {
                      const metric = conversion.total_items_sold > 0 ? row.items_sold : row.views;
                      const barWidth = Math.max(4, Math.round((metric / maxMethodItems) * 100));
                      const isOrganic = row.key === 'organic';
                      return (
                        <tr key={row.key}>
                          <th>{methodNames[row.key] || row.key}</th>
                          <td className="method-bar-cell">
                            <div className="bar-track compact">
                              <div className={`bar-fill ${isOrganic ? 'muted' : 'primary'}`} style={{ width: `${metric > 0 ? barWidth : 0}%` }} />
                            </div>
                          </td>
                          <td>{row.views.toLocaleString('vi-VN')}</td>
                          <td>{row.add_to_carts.toLocaleString('vi-VN')}</td>
                          <td><b>{row.items_sold.toLocaleString('vi-VN')}</b></td>
                          <td>{row.buyers.toLocaleString('vi-VN')}</td>
                          <td>{row.orders.toLocaleString('vi-VN')}</td>
                          <td>{usd(row.gmv_usd)}</td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>

              {(conversion.by_position?.length ?? 0) > 0 && (
                <div className="evaluation-table-wrap">
                  <table className="evaluation-table">
                    <thead>
                      <tr>
                        <th>Vị trí hiển thị</th>
                        <th>Impressions</th>
                        <th>Clicks</th>
                        <th>CTR</th>
                        <th>Món đã mua</th>
                        <th>GMV (USD)</th>
                      </tr>
                    </thead>
                    <tbody>
                      {conversion.by_position!.map(pos => (
                        <tr key={pos.position_bucket}>
                          <th>{pos.position_bucket}</th>
                          <td>{pos.impressions.toLocaleString('vi-VN')}</td>
                          <td>{pos.clicks.toLocaleString('vi-VN')}</td>
                          <td><b>{pctText(pos.ctr)}</b></td>
                          <td>{pos.items_sold.toLocaleString('vi-VN')}</td>
                          <td>{usd(pos.gmv_usd)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </div>
          ) : (
            <div className="empty-inline">Chưa có đơn demo nào. Hãy mở chi tiết / thêm vào giỏ từ các khối gợi ý rồi bấm Đặt hàng để số liệu phễu tự động cập nhật.</div>
          )}
        </>}
    </div>
  );

  if (loading && !conversion) return <section className="evaluation-panel"><Skeletons count={4} /></section>;
  return <section className="evaluation-panel">
    {loading ? <Skeletons count={4} />
      : error ? <ErrorNotice message={error} retry={retry} />
      : !report ? <div className="empty-state"><h1>Chưa có báo cáo đánh giá</h1><p>Chạy benchmark offline để hiện các chỉ số.</p></div>
      : <>
        <div className="section-heading">
          <div>
            <div className="eyebrow"><Sparkles size={14} />KIỂM CHỨNG MUA HÀNG TRÊN TẬP TEST LỊCH SỬ (OFFLINE)</div>
            <h1>Hiệu quả dự đoán người mua &amp; hàng bán ra</h1>
            <p>Đối chiếu danh sách Top-10 gợi ý với giao dịch thực tế phát sinh sau mốc thời gian (chống rò rỉ dữ liệu).</p>
          </div>
        </div>

        <div className="cohort-tabs" role="tablist" aria-label="Nhóm người dùng đánh giá">
          {(['all', 'with_history', 'new_user'] as const).map(item => (
            <button key={item} role="tab" aria-selected={cohort === item} className={cohort === item ? 'selected' : ''} onClick={() => setCohort(item)}>{cohortNames[item]}</button>
          ))}
        </div>

        <div className="evaluation-stats impact-kpi-grid">
          <div className="hero-stat-card">
            <span>{hasPurchaseMetrics ? 'Người mua trúng gợi ý Top-10' : 'Người dùng trúng gợi ý Top-10'}</span>
            <strong>{hitRatio(bestBuyersHit, bestBuyersTotal, bestBuyerRate)}</strong>
            {formatLift(bestBuyerRate, baseBuyerRate) && <em className="lift-badge">{formatLift(bestBuyerRate, baseBuyerRate)}</em>}
            <small>{bestModel ? metricLabel(bestModel.model) : 'ALS + MMR'} ({cohortNames[cohort]})</small>
          </div>
          <div className="hero-stat-card">
            <span>{hasPurchaseMetrics ? 'Sản phẩm thực mua khớp gợi ý' : 'Mặt hàng tương tác khớp gợi ý'}</span>
            <strong>{hitRatio(bestItemsHit, bestItemsTotal, bestItemsRate)}</strong>
            {formatLift(bestItemsRate ?? bestModel?.recall_at_10, baseItemsRate ?? baseline?.recall_at_10) && (
              <em className="lift-badge">{formatLift(bestItemsRate ?? bestModel?.recall_at_10, baseItemsRate ?? baseline?.recall_at_10)}</em>
            )}
            <small>{(bestModel?.purchase_hit_distinct_items ?? bestModel?.hit_distinct_items ?? 0).toLocaleString('vi-VN')} mã hàng khác nhau khớp Top-10</small>
          </div>
          <div className="hero-stat-card">
            <span>{hasPurchaseMetrics ? 'Giá trị hàng mua khớp gợi ý (GMV)' : 'Độ phủ kho hàng (Coverage)'}</span>
            <strong>{hasPurchaseMetrics ? usd(bestModel?.purchase_hit_gmv_usd) : metricValue(bestModel?.coverage, true)}</strong>
            {hasPurchaseMetrics
              ? (formatLift(bestModel?.purchase_gmv_hit_rate_at_10, baseline?.purchase_gmv_hit_rate_at_10) && <em className="lift-badge">{formatLift(bestModel?.purchase_gmv_hit_rate_at_10, baseline?.purchase_gmv_hit_rate_at_10)}</em>)
              : (formatLift(bestModel?.coverage, baseline?.coverage) && <em className="lift-badge">{formatLift(bestModel?.coverage, baseline?.coverage)}</em>)}
            <small>{hasPurchaseMetrics ? `${pctText(bestModel?.purchase_gmv_hit_rate_at_10)} tổng ${usd(bestModel?.purchase_total_gmv_usd)} đơn test` : `Recall@10 ${metricValue(bestModel?.recall_at_10, true)} · NDCG@10 ${metricValue(bestModel?.ndcg_at_10, true)}`}</small>
          </div>
          <div className="hero-stat-card">
            <span>Mua kèm giỏ hàng (FP-Growth)</span>
            <strong>{metricValue(fp?.hit_at_10, true)}</strong>
            <em className="lift-badge">{fp?.rules ?? 0} luật mua kèm</em>
            <small>Đoán trúng món ẩn trên {(fp?.carts ?? 0).toLocaleString('vi-VN')} giỏ test · tin cậy {metricValue(fp?.mean_confidence_of_hits, true)}</small>
          </div>
        </div>

        <div className="chart-grid">
          <div className="chart-card">
            <h3>{hasPurchaseMetrics ? 'Tỷ lệ người MUA trúng gợi ý theo thuật toán' : 'Tỷ lệ người dùng trúng gợi ý Top-10'}</h3>
            <p className="chart-sub">Tỷ lệ người dùng có ít nhất 1 sản phẩm thực mua xuất hiện trong Top-10 gợi ý ({cohortNames[cohort]}).</p>
            <div className="bar-list">
              {testMetrics.map(m => {
                const rate = (hasPurchaseMetrics ? m.purchase_hit_rate_at_10 : m.hit_rate_at_10) || 0;
                const hitU = hasPurchaseMetrics ? m.purchase_hit_users : m.hit_users;
                const totU = hasPurchaseMetrics ? m.purchase_users : m.users;
                const width = Math.max(2, Math.round((rate / maxBuyerRate) * 100));
                const isBest = m.model === 'als_mmr' || m.model === 'als';
                return (
                  <div className="bar-row" key={m.model}>
                    <div className="bar-label-row">
                      <strong>{metricLabel(m.model)}</strong>
                      <span>{hitRatio(hitU, totU, rate)}</span>
                    </div>
                    <div className="bar-track">
                      <div className={`bar-fill ${isBest ? 'primary' : ''}`} style={{ width: `${rate > 0 ? width : 0}%` }} />
                    </div>
                  </div>
                );
              })}
            </div>
          </div>

          <div className="chart-card">
            <h3>So sánh Recall@10, NDCG@10 &amp; Độ phủ kho (Coverage)</h3>
            <p className="chart-sub">Đánh giá đồng thời độ chính xác xếp hạng và tỷ lệ sản phẩm trong kho được tiếp cận người mua.</p>
            <div className="bar-list">
              {testMetrics.map(m => (
                <div className="bar-row grouped" key={m.model}>
                  <div className="bar-label-row">
                    <strong>{metricLabel(m.model)}</strong>
                    <span>Recall <b>{metricValue(m.recall_at_10, true)}</b> · NDCG <b>{metricValue(m.ndcg_at_10, true)}</b> · Phủ <b>{metricValue(m.coverage, true)}</b></span>
                  </div>
                  <div className="mini-bars">
                    <div className="bar-track thin" title="Recall@10"><div className="bar-fill primary" style={{ width: `${Math.min(100, Math.round((m.recall_at_10 || 0) * 100 * 2.5))}%` }} /></div>
                    <div className="bar-track thin" title="NDCG@10"><div className="bar-fill accent" style={{ width: `${Math.min(100, Math.round((m.ndcg_at_10 || 0) * 100 * 2.5))}%` }} /></div>
                    <div className="bar-track thin" title="Coverage"><div className="bar-fill slate" style={{ width: `${Math.min(100, Math.round((m.coverage || 0) * 100))}%` }} /></div>
                  </div>
                </div>
              ))}
              <div className="split-bar-legend compact-legend">
                <span><i className="dot dot-rec" />Recall@10</span>
                <span><i className="dot dot-ndcg" />NDCG@10</span>
                <span><i className="dot dot-cov" />Coverage</span>
              </div>
            </div>
          </div>
        </div>

        <div className="evaluation-meta">
          <span>Dataset: <strong>{report.dataset_version}</strong></span>
          <span>Run: <strong>{report.run_id}</strong></span>
          <span>Test: <strong>{labels?.users ?? 0} user · {labels?.labels ?? 0} nhãn{labels?.purchase_users ? ` (${labels.purchase_users} người mua · ${labels.purchase_items ?? 0} món mua)` : ''}</strong></span>
        </div>

        <div className="evaluation-table-wrap">
          <table className="evaluation-table compact-eval-table">
            <thead>
              <tr>
                <th>Thuật toán</th>
                {hasPurchaseMetrics && <th>Người mua trúng</th>}
                {hasPurchaseMetrics && <th>Hàng mua trúng</th>}
                {hasPurchaseMetrics && <th>GMV khớp gợi ý</th>}
                <th>Recall@10</th>
                <th>Precision@10</th>
                <th>NDCG@10</th>
                <th>MRR@10</th>
                <th>Coverage</th>
                <th>ILD</th>
                <th>Fallback</th>
              </tr>
            </thead>
            <tbody>
              {testMetrics.map((metric: EvaluationMetric) => (
                <tr key={metric.model}>
                  <th>{metricLabel(metric.model)}</th>
                  {hasPurchaseMetrics && <td><b>{hitRatio(metric.purchase_hit_users, metric.purchase_users, metric.purchase_hit_rate_at_10)}</b></td>}
                  {hasPurchaseMetrics && <td>{hitRatio(metric.purchase_hit_items, metric.purchase_items, metric.purchase_item_hit_rate_at_10)}</td>}
                  {hasPurchaseMetrics && <td>{usd(metric.purchase_hit_gmv_usd)} ({pctText(metric.purchase_gmv_hit_rate_at_10)})</td>}
                  <td>{metricValue(metric.recall_at_10, true)}</td>
                  <td>{metricValue(metric.precision_at_10, true)}</td>
                  <td>{metricValue(metric.ndcg_at_10, true)}</td>
                  <td>{metricValue(metric.mrr_at_10, true)}</td>
                  <td>{metricValue(metric.coverage, true)}</td>
                  <td>{metricValue(metric.ild)}</td>
                  <td>{metricValue(metric.fallback_rate, true)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        <div className="evaluation-fp">
          <strong>FP-Growth</strong>
          <span>Hit@10: {metricValue(fp?.hit_at_10, true)}</span>
          <span>Giỏ test: {fp?.carts ?? 0}</span>
          <span>Giỏ có dự đoán: {metricValue(fp?.carts_with_prediction, true)}</span>
          <span>Độ tin cậy trúng: {metricValue(fp?.mean_confidence_of_hits, true)}</span>
          <span>Số luật: {fp?.rules ?? 0}</span>
        </div>

        <div className="metric-guide" aria-label="Ý nghĩa các chỉ số và cách tính">
          <h2>Cách tính các chỉ số</h2>
          <dl>
            <div><dt>Người mua &amp; Hàng mua trúng (Online)</dt><dd>Đếm trực tiếp từ bảng <code>orders</code> và <code>order_items</code> những đơn/món mang <code>recommendation_source ≠ 'organic'</code>.</dd></div>
            <div><dt>Người mua trúng gợi ý (Offline)</dt><dd>Số người phát sinh đơn <code>purchase</code> trong tập test có ít nhất 1 món thực mua nằm trong Top-10 gợi ý (<code>|L₁₀(u) ∩ P_u| ≥ 1</code>).</dd></div>
            <div><dt>Hàng mua trúng &amp; GMV khớp (Offline)</dt><dd>Tổng số lượt sản phẩm thực mua khớp Top-10 (<code>∑|L₁₀(u) ∩ P_u|</code>) nhân đơn giá catalog chia cho tổng giá trị các đơn hàng test.</dd></div>
            <div><dt>Recall@10 · Precision@10</dt><dd><code>Recall@10 = |L₁₀ ∩ R_u| / |R_u|</code> đo độ bao phủ nhu cầu; <code>Precision@10 = |L₁₀ ∩ R_u| / 10</code> đo độ chính xác Top-10.</dd></div>
            <div><dt>NDCG@10 · MRR@10</dt><dd>Đánh giá chất lượng thứ tự xếp hạng: thưởng điểm cao hơn khi sản phẩm đúng xuất hiện ở các vị trí đầu tiên (Top 1–3).</dd></div>
            <div><dt>Coverage · ILD · Cold-start</dt><dd>Độ phủ kho hàng được gợi ý, độ đa dạng nội dung (<code>1 − cosine</code>) và tỷ lệ fallback sang Popularity cho khách mới.</dd></div>
          </dl>
        </div>
      </>}
    {conversionBlock}
  </section>;
}
