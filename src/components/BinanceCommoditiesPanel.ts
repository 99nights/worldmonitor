import { Panel } from './Panel';
import { t } from '@/services/i18n';
import type { BinanceTicker } from '@/services/binance-ws';
import { formatPrice, formatChange, getChangeClass } from '@/utils';
import { escapeHtml } from '@/utils/sanitize';
import { miniSparkline } from '@/utils/sparkline';

function formatVolume(vol: number): string {
  if (vol >= 1_000_000_000) return `$${(vol / 1_000_000_000).toFixed(1)}B`;
  if (vol >= 1_000_000) return `$${(vol / 1_000_000).toFixed(1)}M`;
  if (vol >= 1_000) return `$${(vol / 1_000).toFixed(1)}K`;
  return `$${vol.toFixed(0)}`;
}

export class BinanceCommoditiesPanel extends Panel {
  private lastData: BinanceTicker[] = [];

  constructor() {
    super({ id: 'binance-commodities', title: 'Binance Commodities' });
  }

  public renderTickers(data: BinanceTicker[]): void {
    this.lastData = data;

    if (data.length === 0) {
      this.showRetrying('Connecting to Binance WebSocket...');
      return;
    }

    // Group by category
    const precious = data.filter(t => t.category === 'precious-metals');
    const others = data.filter(t => t.category !== 'precious-metals');

    // Find top movers
    const topMovers = [...data].sort((a, b) => Math.abs(b.change) - Math.abs(a.change)).slice(0, 3);
    const running = [...data].filter(t => t.change > 0).sort((a, b) => b.change - a.change);

    let html = '';

    // Running good indicator
    if (running.length > 0) {
      html += '<div class="binance-running-good">';
      html += '<div class="binance-section-title" style="color:#44ff88">Running Good</div>';
      html += '<div class="commodities-grid">';
      for (const ticker of running.slice(0, 4)) {
        html += this.renderTickerCard(ticker, true);
      }
      html += '</div></div>';
    }

    // Precious metals section
    if (precious.length > 0) {
      html += '<div class="binance-section">';
      html += '<div class="binance-section-title">Precious Metals & Gold Tokens</div>';
      html += '<div class="commodities-grid">';
      for (const ticker of precious) {
        html += this.renderTickerCard(ticker);
      }
      html += '</div></div>';
    }

    // Crypto / other tokens
    if (others.length > 0) {
      html += '<div class="binance-section">';
      html += '<div class="binance-section-title">Major Crypto</div>';
      html += '<div class="commodities-grid">';
      for (const ticker of others) {
        html += this.renderTickerCard(ticker);
      }
      html += '</div></div>';
    }

    // Live indicator
    html += '<div class="binance-live-badge">LIVE via Binance WebSocket</div>';

    this.setContent(html);
  }

  private renderTickerCard(ticker: BinanceTicker, highlight = false): string {
    const changeClass = getChangeClass(ticker.change);
    const border = highlight ? `border-left:2px solid ${ticker.change >= 0 ? '#44ff88' : '#ff4444'}` : '';

    return `
      <div class="commodity-item" style="${border}">
        <div class="commodity-name">${escapeHtml(ticker.display)}</div>
        <div style="font-size:9px;color:var(--text-dim);margin-bottom:2px">${escapeHtml(ticker.commodity)}</div>
        ${miniSparkline(ticker.sparkline, ticker.change, 60, 18)}
        <div class="commodity-price">${formatPrice(ticker.price)}</div>
        <div class="commodity-change ${changeClass}">${formatChange(ticker.change)}</div>
        <div style="font-size:9px;color:var(--text-dim)">Vol ${formatVolume(ticker.quoteVolume)}</div>
      </div>
    `;
  }
}
