import type { Product } from './types';

export const categories: Record<string, string> = {
  computers_tablets: 'Máy tính & tablet', tv_home_theater: 'TV & giải trí', audio: 'Âm thanh', cell_phones: 'Điện thoại', cameras_camcorders: 'Máy ảnh', video_games: 'Gaming', appliances: 'Gia dụng', car_electronics_gps: 'Phụ kiện ô tô', connected_home: 'Nhà thông minh', wearable_technology: 'Thiết bị đeo', musical_instruments: 'Nhạc cụ', toys_games_drones: 'Đồ chơi & drone',
};
export const categoryName = (id: string) => categories[id] || id.replaceAll('_', ' ');
export function price(product: Product): { cents: number; currency: string } | null {
  const raw = product.attributes?.price;
  const currency = product.attributes?.currency || (product.source === 'bestbuy' ? 'USD' : '');
  if (!raw || !['USD', 'VND'].includes(currency) || !/^\d+(\.\d+)?$/.test(raw)) return null;
  const cents = Math.round(Number(raw) * (currency === 'USD' ? 100 : 1));
  if (!Number.isSafeInteger(cents) || cents <= 0) return null;
  return { cents, currency };
}
export function money(cents: number, currency: string) {
  return currency === 'VND' ? `${new Intl.NumberFormat('vi-VN').format(cents)} ₫` : `US$ ${new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 }).format(cents / 100)}`;
}
export function priceLabel(product: Product) { const p = price(product); return p ? money(p.cents, p.currency) : 'Chưa có giá'; }
export function totals(products: Product[]) {
  const values: Record<string, number> = {};
  let missing = 0;
  for (const product of products) { const p = price(product); if (p) values[p.currency] = (values[p.currency] || 0) + p.cents; else missing++; }
  return { values, missing };
}
