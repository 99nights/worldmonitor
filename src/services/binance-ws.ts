/**
 * Binance WebSocket service for real-time commodity & crypto price tracking.
 *
 * Connects to Binance's public WebSocket API (no API key required) and streams
 * live mini-ticker data for commodity-backed tokens (PAXG, XAUT, XAG, XAU)
 * and major crypto assets.
 *
 * Uses the combined stream endpoint:
 *   wss://stream.binance.com:9443/stream?streams=paxgusdt@miniTicker/...
 */

import binanceCommodities from '../../shared/binance-commodities.json';

// ========================================================================
// Types
// ========================================================================

export interface BinanceTicker {
  symbol: string;       // e.g. "PAXGUSDT"
  name: string;         // e.g. "PAX Gold"
  display: string;      // e.g. "PAXG"
  category: string;     // e.g. "precious-metals"
  commodity: string;    // e.g. "Gold"
  price: number;        // current price
  change: number;       // 24h % change
  high: number;         // 24h high
  low: number;          // 24h low
  volume: number;       // 24h volume in quote asset (USDT)
  quoteVolume: number;  // 24h quote volume
  lastUpdate: number;   // timestamp ms
  sparkline: number[];  // recent price samples (in-memory rolling window)
}

interface BinanceMiniTickerMsg {
  e: '24hrMiniTicker';
  E: number;  // event time
  s: string;  // symbol
  c: string;  // close price
  o: string;  // open price
  h: string;  // high price
  l: string;  // low price
  v: string;  // total traded base asset volume
  q: string;  // total traded quote asset volume
}

interface BinanceCombinedMsg {
  stream: string;
  data: BinanceMiniTickerMsg;
}

type TickerCallback = (tickers: BinanceTicker[]) => void;

// ========================================================================
// Constants
// ========================================================================

const WS_BASE = 'wss://stream.binance.com:9443/stream';
const RECONNECT_BASE_MS = 2_000;
const RECONNECT_MAX_MS = 30_000;
const SPARKLINE_MAX = 60;  // keep last 60 price samples (~1 per second)
const STALE_THRESHOLD_MS = 60_000; // consider stale after 60s no update

// ========================================================================
// Service
// ========================================================================

class BinanceWebSocketService {
  private ws: WebSocket | null = null;
  private tickers = new Map<string, BinanceTicker>();
  private listeners: TickerCallback[] = [];
  private reconnectAttempts = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private notifyTimer: ReturnType<typeof setTimeout> | null = null;
  private started = false;
  private disposed = false;

  /** All configured symbols (lowercased for stream names). */
  private readonly symbols: string[];
  private readonly tokenMeta: Map<string, { name: string; display: string; category: string; commodity: string }>;

  constructor() {
    this.symbols = binanceCommodities.tokens.map(t => t.symbol.toLowerCase());
    this.tokenMeta = new Map(
      binanceCommodities.tokens.map(t => [
        t.symbol.toUpperCase(),
        { name: t.name, display: t.display, category: t.category, commodity: t.commodity },
      ]),
    );
  }

  /** Subscribe to ticker updates. Returns unsubscribe function. */
  subscribe(cb: TickerCallback): () => void {
    this.listeners.push(cb);
    // Immediately fire with current state if we have data
    if (this.tickers.size > 0) {
      cb(this.getAll());
    }
    if (!this.started) this.start();
    return () => {
      this.listeners = this.listeners.filter(l => l !== cb);
      if (this.listeners.length === 0) this.stop();
    };
  }

  /** Get all current tickers sorted by volume (highest first). */
  getAll(): BinanceTicker[] {
    return [...this.tickers.values()].sort((a, b) => b.quoteVolume - a.quoteVolume);
  }

  /** Get tickers for a specific commodity category. */
  getByCategory(category: string): BinanceTicker[] {
    return this.getAll().filter(t => t.category === category);
  }

  /** Get the top movers (by absolute % change). */
  getTopMovers(n = 5): BinanceTicker[] {
    return this.getAll()
      .sort((a, b) => Math.abs(b.change) - Math.abs(a.change))
      .slice(0, n);
  }

  /** Get best performing tokens (highest positive change). */
  getRunningGood(n = 5): BinanceTicker[] {
    return this.getAll()
      .filter(t => t.change > 0)
      .sort((a, b) => b.change - a.change)
      .slice(0, n);
  }

  // ---- Internal ----

  private start(): void {
    if (this.started || this.disposed) return;
    this.started = true;
    this.connect();
  }

  private stop(): void {
    this.started = false;
    this.disposed = true;
    if (this.ws) {
      this.ws.onclose = null;
      this.ws.close();
      this.ws = null;
    }
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    if (this.notifyTimer) clearTimeout(this.notifyTimer);
  }

  private connect(): void {
    if (this.disposed) return;

    const streams = this.symbols.map(s => `${s}@miniTicker`).join('/');
    const url = `${WS_BASE}?streams=${streams}`;

    try {
      this.ws = new WebSocket(url);
    } catch {
      this.scheduleReconnect();
      return;
    }

    this.ws.onopen = () => {
      console.log(`[Binance WS] Connected — streaming ${this.symbols.length} symbols`);
      this.reconnectAttempts = 0;
    };

    this.ws.onmessage = (event) => {
      try {
        const msg: BinanceCombinedMsg = JSON.parse(event.data as string);
        this.handleTicker(msg.data);
      } catch { /* ignore parse errors */ }
    };

    this.ws.onerror = () => {
      console.warn('[Binance WS] Error — will reconnect');
    };

    this.ws.onclose = () => {
      console.log('[Binance WS] Disconnected');
      this.ws = null;
      if (this.started && !this.disposed) this.scheduleReconnect();
    };
  }

  private handleTicker(data: BinanceMiniTickerMsg): void {
    if (data.e !== '24hrMiniTicker') return;

    const symbol = data.s;
    const meta = this.tokenMeta.get(symbol);
    if (!meta) return;

    const price = parseFloat(data.c);
    const open = parseFloat(data.o);
    const change = open > 0 ? ((price - open) / open) * 100 : 0;

    const existing = this.tickers.get(symbol);
    const sparkline = existing?.sparkline ?? [];

    // Add price to sparkline (throttle: only if different from last)
    if (sparkline.length === 0 || sparkline[sparkline.length - 1] !== price) {
      sparkline.push(price);
      if (sparkline.length > SPARKLINE_MAX) sparkline.shift();
    }

    this.tickers.set(symbol, {
      symbol,
      name: meta.name,
      display: meta.display,
      category: meta.category,
      commodity: meta.commodity,
      price,
      change,
      high: parseFloat(data.h),
      low: parseFloat(data.l),
      volume: parseFloat(data.v),
      quoteVolume: parseFloat(data.q),
      lastUpdate: data.E,
      sparkline,
    });

    this.scheduleNotify();
  }

  /** Batch notifications to avoid flooding listeners on every tick. */
  private scheduleNotify(): void {
    if (this.notifyTimer) return;
    this.notifyTimer = setTimeout(() => {
      this.notifyTimer = null;
      const all = this.getAll();
      for (const cb of this.listeners) {
        try { cb(all); } catch { /* ignore listener errors */ }
      }
    }, 500); // notify at most 2x per second
  }

  private scheduleReconnect(): void {
    if (this.disposed || this.reconnectTimer) return;
    const delay = Math.min(RECONNECT_BASE_MS * 2 ** this.reconnectAttempts, RECONNECT_MAX_MS);
    this.reconnectAttempts++;
    console.log(`[Binance WS] Reconnecting in ${delay}ms (attempt ${this.reconnectAttempts})`);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, delay);
  }
}

// Singleton
export const binanceWs = new BinanceWebSocketService();

// ========================================================================
// Helper: fetch initial snapshot via REST (for SSR / first paint)
// ========================================================================

export async function fetchBinanceCommoditySnapshot(): Promise<BinanceTicker[]> {
  const symbols = binanceCommodities.tokens.map(t => t.symbol.toUpperCase());
  const meta = new Map(
    binanceCommodities.tokens.map(t => [
      t.symbol.toUpperCase(),
      { name: t.name, display: t.display, category: t.category, commodity: t.commodity },
    ]),
  );

  try {
    const resp = await fetch('https://api.binance.com/api/v3/ticker/24hr', {
      signal: AbortSignal.timeout(10_000),
    });
    if (!resp.ok) return [];

    const data: Array<{
      symbol: string;
      lastPrice: string;
      openPrice: string;
      highPrice: string;
      lowPrice: string;
      volume: string;
      quoteVolume: string;
    }> = await resp.json();

    const symbolSet = new Set(symbols);
    return data
      .filter(d => symbolSet.has(d.symbol))
      .map(d => {
        const m = meta.get(d.symbol)!;
        const price = parseFloat(d.lastPrice);
        const open = parseFloat(d.openPrice);
        return {
          symbol: d.symbol,
          name: m.name,
          display: m.display,
          category: m.category,
          commodity: m.commodity,
          price,
          change: open > 0 ? ((price - open) / open) * 100 : 0,
          high: parseFloat(d.highPrice),
          low: parseFloat(d.lowPrice),
          volume: parseFloat(d.volume),
          quoteVolume: parseFloat(d.quoteVolume),
          lastUpdate: Date.now(),
          sparkline: [price],
        };
      })
      .sort((a, b) => b.quoteVolume - a.quoteVolume);
  } catch {
    return [];
  }
}
