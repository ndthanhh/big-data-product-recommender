import { useState } from 'react';
import { ArrowRight, Check, ImageOff, Plus, RefreshCw, Sparkles } from 'lucide-react';
import type { Product, ResolvedRecommendations } from './types';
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
  popularity: 'Phổ biến', session: 'Kết hợp theo phiên',
};

interface CardProps { product: Product; inCart: boolean; open: (p: Product) => void; add: (p: Product) => void; eager?: boolean; recommendationMethod?: string; catalogSource?: 'random' | 'catalog' }
export function ProductCard({ product, inCart, open, add, eager, recommendationMethod, catalogSource = 'catalog' }: CardProps) {
  const sourceLine = recommendationMethod !== undefined
    ? `Thuật toán: ${methodNames[recommendationMethod] || recommendationMethod || 'Chưa rõ'}`
    : `Nguồn: ${catalogSource === 'random' ? 'Khám phá ngẫu nhiên' : 'Danh mục sản phẩm'}`;
  return <article className="product-card">
    <button className="image-button" onClick={() => open(product)} aria-label={`Xem ${product.name}`}><ProductImage product={product} eager={eager} /></button>
    <div className="card-body"><span className="product-category">{categoryName(product.category_id)}</span>
      <button className="product-title" onClick={() => open(product)} title={product.name}>{product.name}</button>
      <span className="recommendation-method">{sourceLine}</span>
      <div className={`product-price ${priceLabel(product) === 'Chưa có giá' ? 'unknown' : ''}`}>{priceLabel(product)}</div>
      <button className={`add-button ${inCart ? 'added' : ''}`} disabled={inCart} onClick={() => add(product)} aria-label={`${inCart ? 'Đã trong giỏ' : 'Thêm vào giỏ'}: ${product.name}`}>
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

export function Recommendations({ title, subtitle, requestKey, load, cart, open, add }: {
  title: string; subtitle: string; requestKey: string; load: () => Promise<ResolvedRecommendations>; cart: Product[];
  open: (p: Product) => void; add: (p: Product) => void;
}) {
  const [retry, setRetry] = useState(0);
  const response = useResource(`${requestKey}|${retry}`, load);
  return <section className="recommendations"><div className="section-heading"><div><div className="eyebrow"><Sparkles size={14} />GỢI Ý THÔNG MINH</div><h2>{title}</h2><p>{subtitle}</p></div><ArrowRight className="section-arrow" size={25} /></div>
    {response.error ? <ErrorNotice message={response.error} retry={() => setRetry(r => r + 1)} />
      : !response.value ? <Skeletons />
      : !response.value.products.length ? <div className="empty-inline">Chưa có gợi ý phù hợp trong ngữ cảnh này.</div>
      : <div className="product-grid">{response.value.products.map(product => <ProductCard key={product.product_id} product={product} recommendationMethod={response.value?.methods?.[product.product_id] || ''} inCart={cart.some(p => p.product_id === product.product_id)} open={open} add={add} />)}</div>}
  </section>;
}
