import { useDeferredValue, useEffect, useMemo, useState, useSyncExternalStore } from 'react';
import { ArrowLeft, ArrowRight, AudioLines, BarChart3, Camera, Check, ChevronDown, ChevronLeft, ChevronRight, Cpu, Gamepad2, Headphones, Home, Laptop, LayoutGrid, LoaderCircle, Package, Search, Settings2, ShieldCheck, ShoppingBag, ShoppingCart, SlidersHorizontal, Smartphone, Sparkles, Trash2, Truck, UserRound, X, Zap } from 'lucide-react';
import { api, ApiClient } from './api';
import { ShopStore } from './store';
import { EvaluationPanel, ProductCard, ProductImage, Recommendations, Skeletons, ErrorNotice } from './components';
import { useCatalog, useResource } from './hooks';
import { catalogPage, combineRecommendationSources } from './catalogMix';
import { categories, categoryName, money, priceLabel, totals } from './presentation';
import type { ItemAttribution, Product, RecommendationResponse, ResolvedRecommendations } from './types';

const shopStore = new ShopStore(typeof sessionStorage === 'undefined' ? undefined : sessionStorage);
const icons = [Laptop, Home, Headphones, Smartphone, Camera, Gamepad2, Package, Truck, Home, Zap, AudioLines, Cpu];
const PAGE_SIZE = 20;

export default function App({ store = shopStore, client = api }: { store?: ShopStore; client?: ApiClient }) {
  const state = useSyncExternalStore(store.subscribe, store.getSnapshot);
  const [catalogRetry, setCatalogRetry] = useState(0);
  const catalog = useCatalog(client, catalogRetry);
  const [query, setQuery] = useState('');
  const deferredQuery = useDeferredValue(query);
  const [category, setCategory] = useState('');
  const [page, setPage] = useState(0);
  const [settings, setSettings] = useState(false);
  const [userDraft, setUserDraft] = useState(state.userId);
  const [userError, setUserError] = useState('');
  const [randomUserLoading, setRandomUserLoading] = useState(false);
  const [toast, setToast] = useState('');
  useEffect(() => { setUserDraft(state.userId); }, [state.userId]);
  useEffect(() => { if (!toast) return; const timer = setTimeout(() => setToast(''), 3000); return () => clearTimeout(timer); }, [toast]);
  useEffect(() => { void store.flush(client.event); }, [store, client]);
  useEffect(() => { const online = () => { void store.flush(client.event); }; window.addEventListener('online', online); return () => window.removeEventListener('online', online); }, [store, client]);
  const filtered = useMemo(() => {
    const text = deferredQuery.toLocaleLowerCase('vi').trim();
    return catalog.products.filter(p => (!category || p.category_id === category) && (!text || `${p.name} ${p.brand || ''} ${categoryName(p.category_id)}`.toLocaleLowerCase('vi').includes(text)));
  }, [catalog.products, deferredQuery, category]);
  const hasFilter = !!(deferredQuery.trim() || category);
  const allCatalog = state.page === 'catalog' && !hasFilter;
  const hasInteractions = state.interactedProductIds.length > 0 || !!state.lastOrder;
  const recommendationLimit = hasInteractions ? 17 : 10;
  const evaluation = useResource(state.page === 'evaluation' ? 'evaluation' : 'evaluation-idle', () => state.page === 'evaluation' ? client.evaluation() : Promise.resolve(undefined));
  const conversion = useResource(
    state.page === 'evaluation' ? `conversion|${state.lastOrder?.order_id || ''}|${state.revision}` : 'conversion-idle',
    () => state.page === 'evaluation' ? client.conversion() : Promise.resolve(undefined),
  );
  const cartIds = state.cart.map(p => p.product_id).sort();
  const catalogSuggestions = useResource(JSON.stringify(['catalog-mix', recommendationLimit, allCatalog, catalog.loading, catalog.products.length, catalogRetry, state.userId, state.abOverride, state.sessionId, state.catalogVisit, state.interactedProductIds, cartIds, state.lastOrder?.order_id, state.useSession]), async (): Promise<ResolvedRecommendations> => {
    if (!allCatalog || catalog.loading || catalog.error) return { runId: '', products: [] };
    const byId = new Map(catalog.products.map(product => [product.product_id, product]));
    const ab = state.abOverride ?? undefined;
    const resolveRows = (response: RecommendationResponse): ResolvedRecommendations => {
      const available = response.items.filter(row => byId.has(row.product_id));
      const requestIds = response.rec_request_id
        ? Object.fromEntries(available.map(row => [row.product_id, response.rec_request_id!]))
        : undefined;
      return {
        runId: response.run_id,
        recRequestId: response.rec_request_id ?? null,
        abGroup: response.ab_group,
        products: available.map(row => byId.get(row.product_id)!),
        methods: Object.fromEntries(available.map(row => [row.product_id, row.method])),
        requestIds,
        positions: Object.fromEntries(available.map(row => [row.product_id, row.rank])),
      };
    };
    const popular = resolveRows(await client.popularRows(recommendationLimit, state.userId, state.sessionId, ab, 'home'));
    if (!hasInteractions) return popular;
    await store.flush(client.event);
    const lastProduct = state.interactedProductIds.at(-1);
    const basket = cartIds.length ? cartIds : state.lastOrder?.product_ids || [];
    const requests = [client.personalizedRows(state.userId, undefined, 50, ab, 'home')];
    if (state.useSession && !store.getSnapshot().pending.length) requests.push(client.personalizedRows(state.userId, state.sessionId, 50, ab, 'home'));
    if (lastProduct) requests.push(client.substitutesRows(lastProduct, 50, state.userId, state.sessionId, ab, 'home'));
    if (basket.length) requests.push(client.complementsRows(basket, 50, state.userId, state.sessionId, ab, 'home'));
    const settled = await Promise.allSettled(requests);
    const sources = [popular, ...settled.filter((result): result is PromiseFulfilledResult<RecommendationResponse> => result.status === 'fulfilled').map(result => resolveRows(result.value))];
    return { ...combineRecommendationSources(sources, recommendationLimit, [...state.interactedProductIds, ...basket]), partialFailures: settled.filter(result => result.status === 'rejected').length };
  });
  const mixed = catalogPage(catalog.products, allCatalog ? catalogSuggestions.value?.products || [] : [], state.sessionId, state.catalogVisit, page, recommendationLimit);
  const pageCount = hasFilter ? Math.max(1, Math.ceil(filtered.length / PAGE_SIZE)) : mixed.pageCount;
  const currentPage = Math.min(page, pageCount - 1);
  const shown = hasFilter ? filtered.slice(currentPage * PAGE_SIZE, (currentPage + 1) * PAGE_SIZE)
    : currentPage === page ? mixed.items : catalogPage(catalog.products, allCatalog ? catalogSuggestions.value?.products || [] : [], state.sessionId, state.catalogVisit, currentPage, recommendationLimit).items;
  const summary = totals(state.cart);
  const featuredProducts = useMemo(() => {
    const featured = ['audio', 'computers_tablets', 'video_games']
      .map(id => catalog.products.find(product => product.category_id === id && product.image_url && /headphone|headset|laptop|tablet|controller|keyboard/i.test(product.name))
        || catalog.products.find(product => product.category_id === id && product.image_url))
      .filter((product): product is Product => !!product);
    return [...featured, ...catalog.products.filter(product => product.image_url && !featured.includes(product))].slice(0, 3);
  }, [catalog.products]);

  function open(product: Product, attribution?: ItemAttribution) { store.open(product, attribution); void store.flush(client.event); window.scrollTo({ top: 0, behavior: 'smooth' }); }
  function add(product: Product, attribution?: ItemAttribution) { if (store.getSnapshot().orderAttempt) { setToast('Hãy hoàn tất đơn đang chờ trước khi sửa giỏ.'); return; } store.add(product, attribution); setToast(`Đã thêm ${product.name} vào giỏ`); void store.flush(client.event); }
  function home(refresh: unknown = true) { store.navigate('catalog', refresh !== false); }
  function chooseCategory(value: string) { setCategory(value); setPage(0); home(false); }
  function resetCatalog() { setQuery(''); setCategory(''); setPage(0); }
  async function chooseRandomUser() {
    setRandomUserLoading(true);
    setUserError('');
    try {
      const { user_id } = await client.randomTrainedUser();
      store.changeUser(user_id);
      resetCatalog();
      setSettings(false);
      void store.flush(client.event);
    } catch (error) {
      setUserError((error as Error).message);
    } finally {
      setRandomUserLoading(false);
    }
  }

  return <>
    <header className="site-header">
      <div className="top-line"><div className="container top-line-inner"><span>Khám phá công nghệ. Tìm đúng gu bạn.</span><span><Sparkles size={12} />Gợi ý theo sở thích của bạn</span></div></div>
      <div className="container main-header">
        <button className="brand" onClick={() => home()} aria-label="Gợi Ý Shop — trang chủ"><span className="brand-icon"><ShoppingBag size={28} strokeWidth={1.7} /></span><span>Gợi Ý<span className="brand-light">Shop</span><small>MUA SẮM THEO GU CỦA BẠN</small></span></button>
        <div className="search-wrap"><Search size={20} /><input aria-label="Tìm kiếm sản phẩm" placeholder="Bạn đang tìm món đồ nào?" value={query} onChange={e => { setQuery(e.target.value); setPage(0); home(false); }} />{query && <button className="icon-button" aria-label="Xóa tìm kiếm" onClick={() => { setQuery(''); setPage(0); }}><X size={16} /></button>}<button className="search-button" aria-label="Tìm kiếm" onClick={() => home(false)}><Search size={21} /></button></div>
        <div className="header-actions"><button className={`header-action ${settings ? 'active' : ''}`} onClick={() => setSettings(v => !v)} aria-label="Thiết lập người dùng" aria-expanded={settings}><UserRound size={23} /><span><small>Xin chào,</small><strong>{state.userId}</strong></span><ChevronDown size={13} /></button><span className="header-divider" /><button className="cart-header" onClick={() => store.navigate('cart')} aria-label={`Giỏ hàng, ${state.cart.length} sản phẩm`}><span className="cart-icon"><ShoppingCart size={25} /><b>{state.cart.length}</b></span><span>Giỏ hàng</span></button></div>
      </div>
      <nav className="container quick-nav" aria-label="Điều hướng chính"><button className={state.page === 'catalog' ? 'current' : ''} onClick={() => home()}><LayoutGrid size={16} />Khám phá sản phẩm</button><button className={state.page === 'detail' ? 'current' : ''} disabled={!state.selected} onClick={() => { store.navigate('detail'); void store.flush(client.event); }}>Sản phẩm đang xem</button><button className={state.page === 'cart' ? 'current' : ''} onClick={() => store.navigate('cart')}>Giỏ hàng của tôi</button><button className={state.page === 'evaluation' ? 'current' : ''} onClick={() => store.navigate('evaluation', false)}><BarChart3 size={16} />Đánh giá mô hình</button><span className="nav-tag"><Zap size={14} />Dành riêng cho bạn</span></nav>
    </header>

    {settings && <div className="container"><section className="settings-panel" aria-label="Thiết lập trải nghiệm"><div><Settings2 size={20} /><h2>Thiết lập trải nghiệm</h2><span className="demo-label">USER DEMO</span></div><form onSubmit={e => { e.preventDefault(); try { store.changeUser(userDraft); resetCatalog(); setUserError(''); setSettings(false); void store.flush(client.event); } catch (error) { setUserError((error as Error).message); } }}><label htmlFor="demo-user">Mã người dùng</label><input id="demo-user" value={userDraft} maxLength={128} onChange={e => setUserDraft(e.target.value)} /><button className="button primary" type="submit">Áp dụng</button><button className="button secondary" type="button" disabled={randomUserLoading} onClick={() => void chooseRandomUser()}>{randomUserLoading ? 'Đang chọn...' : 'Chọn người dùng mẫu'}</button></form><label className="session-toggle"><input type="checkbox" checked={state.useSession} onChange={e => store.toggleSession(e.target.checked)} /><span>Cập nhật gợi ý theo tương tác trong phiên</span></label><div className="ab-selector" role="group" aria-label="Nhóm A/B Holdout"><span>Nhóm thử nghiệm A/B:</span><button type="button" className={!state.abOverride ? 'selected' : ''} onClick={() => store.setAbOverride(null)}>Tự động (80/20)</button><button type="button" className={state.abOverride === 'treatment' ? 'selected' : ''} onClick={() => store.setAbOverride('treatment')}>Nhóm A · Mô hình</button><button type="button" className={state.abOverride === 'control' ? 'selected' : ''} onClick={() => store.setAbOverride('control')}>Nhóm B · Đối chứng</button></div>{userError && <p role="alert" className="form-error">{userError}</p>}<p className="muted">Đổi người dùng sẽ bắt đầu phiên và giỏ mới. Nhóm B (Control) chỉ hiển thị gợi ý phổ biến làm đối chứng.</p></section></div>}

    <main className="container">
      {state.error && <ErrorNotice message={`${state.pending.length} sự kiện đang chờ gửi. ${state.error}`} retry={() => { void store.flush(client.event); }} />}
      {state.failed.length > 0 && <details className="failed-events"><summary>{state.failed.length} sự kiện không được máy chủ chấp nhận</summary>{state.failed.map(({ payload, message }) => <p key={payload.event_id}>{payload.product_id}: {message}</p>)}</details>}
      {state.storageError && <ErrorNotice message="Trình duyệt không lưu được trạng thái. Giữ trang mở để không mất hàng đợi chưa gửi." />}

      {state.page === 'evaluation' && <EvaluationPanel report={evaluation.value} loading={!evaluation.value && !evaluation.error} error={evaluation.error} conversion={conversion.value} conversionLoading={!conversion.value && !conversion.error} conversionError={conversion.error} retry={() => window.location.reload()} />}

      {state.page === 'catalog' && <>
        {!query && !category && <section className="hero"><div className="hero-copy"><span className="hero-badge"><Sparkles size={14} />MỖI SỞ THÍCH, MỘT LỰA CHỌN</span><h1>Khám phá món đồ<br /><em>hợp gu của bạn.</em></h1><p>Từ công nghệ bạn yêu đến những tiện ích mỗi ngày.<br />Càng khám phá, càng tìm thấy những lựa chọn dành riêng cho bạn.</p><div className="hero-actions"><a className="hero-cta" href="#catalog">Khám phá sản phẩm<ArrowRight size={18} /></a><a className="hero-secondary" href="#categories">Xem danh mục<ChevronDown size={15} /></a></div><div className="hero-footnote"><span><Sparkles size={14} />Gợi ý theo tương tác</span><span><Check size={14} />Nguồn đề xuất rõ ràng</span></div></div><div className="hero-visual" aria-hidden="true"><span className="hero-orbit" /><span className="hero-visual-caption">TÌM THẤY ĐIỀU BẠN THÍCH</span><div className="visual-label"><span className="visual-label-icon"><Sparkles size={20} /></span><span>Một chút khám phá.<br /><strong>Nhiều hơn sự phù hợp.</strong></span></div>{featuredProducts.map((p, i) => <div className={`hero-product hero-product-${i}`} key={p.product_id}><ProductImage product={p} eager /><span>{categoryName(p.category_id)}</span><strong>{priceLabel(p)}</strong></div>)}</div></section>}

        <section id="categories" className="category-section" aria-label="Danh mục sản phẩm"><button className={`category-item ${category === '' ? 'selected' : ''}`} aria-pressed={category === ''} onClick={() => chooseCategory('')}><span className="category-icon"><LayoutGrid size={23} strokeWidth={1.5} /></span><span>Tất cả</span></button>{Object.entries(categories).map(([id, label], i) => { const Icon = icons[i]; return <button key={id} className={`category-item ${category === id ? 'selected' : ''}`} aria-pressed={category === id} onClick={() => chooseCategory(id)}><span className="category-icon"><Icon size={23} strokeWidth={1.5} /></span><span>{label}</span></button>; })}</section>

        <section id="catalog" className="catalog-section"><div className="section-heading"><div><div className="eyebrow"><span className="orange-dot" />KHÁM PHÁ MỖI NGÀY</div><h2>{query ? `Kết quả cho “${query}”` : category ? categoryName(category) : 'Tìm món đồ tiếp theo của bạn'}</h2></div><div className="catalog-meta">{catalog.loading && <LoaderCircle className="spin" size={14} />}<span>{filtered.length} sản phẩm{catalog.loading ? ' · đang tải thêm' : ''}</span><span className="filter-label"><SlidersHorizontal size={15} />Danh mục</span></div></div><p className="source-note">Giá tham khảo từ catalog Best Buy (USD), có thể khác giá bán hiện tại.</p>
          {!hasFilter && <p className="catalog-mix-note">{catalog.loading ? 'Đang tải danh mục và gợi ý...' : catalog.error || (catalogSuggestions.value ? hasInteractions ? `${mixed.recommendedCount} gợi ý từ các thuật toán · ${mixed.items.length - mixed.recommendedCount} sản phẩm khám phá` : `${mixed.recommendedCount} sản phẩm phổ biến · ${mixed.items.length - mixed.recommendedCount} sản phẩm khám phá` : catalogSuggestions.error || 'Đang tải gợi ý...')}</p>}
          {catalog.error && <ErrorNotice message={catalog.error} retry={() => setCatalogRetry(n => n + 1)} />}
          {!!catalogSuggestions.value?.partialFailures && <ErrorNotice message="Một số thuật toán chưa tải được. Đang hiển thị các gợi ý còn lại." retry={() => home()} />}
          {(!catalog.products.length && catalog.loading) || (allCatalog && (catalog.loading || (!catalogSuggestions.value && !catalogSuggestions.error))) ? <Skeletons count={8} /> : <div className="product-grid">{shown.map((p, index) => { const isRecommendation = allCatalog && currentPage === 0 && index < mixed.recommendedCount; return <ProductCard key={p.product_id} product={p} recommendationMethod={isRecommendation ? catalogSuggestions.value?.methods?.[p.product_id] || '' : undefined} recRequestId={isRecommendation ? catalogSuggestions.value?.requestIds?.[p.product_id] ?? catalogSuggestions.value?.recRequestId ?? null : null} recPosition={isRecommendation ? catalogSuggestions.value?.positions?.[p.product_id] ?? (index + 1) : null} catalogSource={hasFilter ? 'catalog' : 'random'} inCart={state.cart.some(c => c.product_id === p.product_id)} open={open} add={add} eager={index < 4} />; })}</div>}
          {!shown.length && !catalog.loading && !catalog.error && <div className="empty-state"><Search size={36} /><h3>Chưa tìm thấy sản phẩm</h3><p>Thử từ khóa khác hoặc chọn tất cả danh mục.</p><button className="button secondary" onClick={() => { setQuery(''); chooseCategory(''); }}>Xem tất cả</button></div>}
          {pageCount > 1 && <nav className="pagination" aria-label="Phân trang"><button aria-label="Trang trước" disabled={!currentPage} onClick={() => setPage(currentPage - 1)}><ChevronLeft size={18} /></button>{Array.from({ length: Math.min(pageCount, 5) }, (_, i) => Math.min(Math.max(currentPage - 2, 0), Math.max(pageCount - 5, 0)) + i).map(p => <button className={p === currentPage ? 'selected' : ''} aria-current={p === currentPage ? 'page' : undefined} key={p} onClick={() => setPage(p)}>{p + 1}</button>)}<span>/ {pageCount}</span><button aria-label="Trang sau" disabled={currentPage >= pageCount - 1} onClick={() => setPage(currentPage + 1)}><ChevronRight size={18} /></button></nav>}
        </section>
      </>}

      {state.page === 'detail' && state.selected && <>
        <button className="back-link" onClick={home}><ArrowLeft size={16} />Trở về danh mục</button><div className="breadcrumb">Danh mục<ChevronRight size={13} />{categoryName(state.selected.category_id)}</div>
        <section className="product-detail"><div className="detail-image"><ProductImage product={state.selected} eager /></div><div className="detail-copy"><div className="eyebrow">{categoryName(state.selected.category_id)}</div><h1>{state.selected.name}</h1>{state.selected.brand && <p className="muted">Thương hiệu: <strong>{state.selected.brand}</strong></p>}<div className="detail-price">{priceLabel(state.selected)}<small>Giá tham khảo theo catalog nguồn</small></div><p className="detail-description">{state.selected.description || 'Chưa có mô tả chi tiết cho sản phẩm này.'}</p><button className="button primary detail-add" disabled={state.cart.some(p => p.product_id === state.selected!.product_id)} onClick={() => add(state.selected!)}><ShoppingCart size={19} />{state.cart.some(p => p.product_id === state.selected!.product_id) ? 'Đã có trong giỏ hàng' : 'Thêm vào giỏ hàng'}</button><div className="detail-note"><ShieldCheck size={18} /><span>Xem gợi ý thay thế bên dưới để so sánh thêm các lựa chọn.</span></div></div></section>
        <Recommendations title="Có thể bạn cũng thích" subtitle="Các lựa chọn thay thế cùng danh mục với sản phẩm đang xem." requestKey={`substitutes|${state.selected.product_id}|${state.abOverride || 'auto'}`} load={() => client.substitutes(state.selected!.product_id, 10, state.userId, state.sessionId, state.abOverride ?? undefined, 'pdp')} cart={state.cart} open={open} add={add} surface="substitute" />
      </>}

      {state.page === 'cart' && <>
        <button className="back-link" onClick={home}><ArrowLeft size={16} />Tiếp tục khám phá</button><div className="section-heading cart-heading"><div><div className="eyebrow">MÓN ĐỒ BẠN ĐÃ CHỌN</div><h1>Giỏ hàng của bạn <span>({state.cart.length})</span></h1></div>{!!state.cart.length && <button className="text-button" onClick={() => store.clearCart()}><Trash2 size={15} />Xóa giỏ hàng</button>}</div>
        {state.lastOrder && <div className="order-confirmation" role="status"><Check size={19} /><span>Đặt hàng thành công. Mã đơn: <strong>{state.lastOrder.order_id}</strong></span></div>}
        {state.checkoutError && <ErrorNotice message={state.checkoutError} />}
        {!state.cart.length ? <div className="empty-state"><span className="empty-icon"><ShoppingBag size={45} strokeWidth={1.3} /></span><h2>Giỏ hàng đang chờ món đồ đầu tiên</h2><p>Khám phá sản phẩm và thêm những lựa chọn hợp gu bạn.</p><button className="button primary" onClick={home}>Khám phá ngay<ArrowRight size={17} /></button></div>
          : <div className="cart-layout"><div className="cart-items" tabIndex={state.cart.length > 5 ? 0 : undefined} aria-label="Sản phẩm trong giỏ hàng">{state.cart.map(p => <article className="cart-item" key={p.product_id}><button className="image-button" onClick={() => open(p)}><ProductImage product={p} /></button><div className="cart-item-copy"><span className="product-category">{categoryName(p.category_id)}</span><button className="cart-item-title" onClick={() => open(p)}>{p.name}</button><span className="cart-quantity">1 sản phẩm</span></div><div className="cart-item-actions"><strong>{priceLabel(p)}</strong><button disabled={!!state.orderAttempt} onClick={() => store.remove(p.product_id)} aria-label={`Bỏ khỏi giỏ: ${p.name}`}><Trash2 size={15} />Bỏ khỏi giỏ</button></div></article>)}</div><aside className="order-summary"><h2>Tóm tắt giỏ hàng</h2><div><span>Sản phẩm đã chọn</span><b>{state.cart.length}</b></div><div className="summary-total"><span>Tạm tính</span><strong>{Object.entries(summary.values).map(([currency, cents]) => money(cents, currency)).join(' + ') || 'Chưa có giá'}</strong></div><p>Giá tham khảo; chưa bao gồm thuế và phí vận chuyển. Mỗi món được tính một lần.</p>{summary.missing > 0 && <p>{summary.missing} món thiếu giá chưa được tính.</p>}<button className="button primary" disabled={state.checkoutBusy} onClick={() => { void store.checkout(client.event, client.order); }}><ShoppingBag size={17} />{state.checkoutBusy ? 'Đang đặt hàng...' : state.orderAttempt ? 'Thử lại đặt hàng' : 'Đặt hàng'}</button><button className="button secondary" disabled={!!state.orderAttempt} onClick={home}>Tiếp tục mua sắm<ArrowRight size={17} /></button><span className="summary-note"><ShoppingBag size={14} />Đơn demo hoàn tất ngay, không thanh toán hoặc xuất hóa đơn</span></aside></div>}
        {!!state.cart.length && <Recommendations title="Hoàn thiện lựa chọn của bạn" subtitle="Gợi ý mua kèm từ luật FP-Growth của các sản phẩm trong giỏ." requestKey={`complements|${cartIds.join(',')}|${state.abOverride || 'auto'}`} load={() => client.complements(cartIds, 10, state.userId, state.sessionId, state.abOverride ?? undefined, 'cart')} cart={state.cart} open={open} add={add} surface="complement" />}
      </>}
    </main>
    <footer className="site-footer"><div className="container footer-inner"><button className="brand footer-brand" onClick={home}><ShoppingBag size={25} />Gợi Ý Shop</button><p>Mỗi sở thích, một hành trình khám phá.</p><span>Hệ thống gợi ý sản phẩm · Nhóm 1</span></div></footer>
    {toast && <div className="toast" role="status"><span><Check size={17} /></span>{toast}<button aria-label="Đóng thông báo" onClick={() => setToast('')}><X size={15} /></button></div>}
  </>;
}
