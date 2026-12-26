import { readFileSync } from 'node:fs';
import { Readable } from 'node:stream';
import { BPS, runBars, type BarsState, type BuyInput, type OrderInput } from './vendor/makefun-bars.ts';

const LOOKBACK_BARS = 12;
const MOMENTUM_TOP_N = 3;
const MAX_SLIPPAGE_BPS = 10_000;
const TRAIL_STOP_BPS = 1_200;

/** Each universe symbol's latest close as of every batch so far (null before its first bar), by seq. */
const history = new Map<string, (bigint | null)[]>();
/** Highest close seen while holding a symbol (close at entry decision otherwise), for the trailing stop. */
const highWater = new Map<string, bigint>();
/** The next rebalance bar; set from hello: max(LOOKBACK_BARS, the warm-up's batches). */
let nextRebalance = LOOKBACK_BARS;
/** The symbols to buy on this batch, chosen on the rebalance bar before it (whose sells have now filled). */
let entering: string[] | null = null;

/** How many symbols it holds at most: MOMENTUM_TOP_N unless a cap is tighter. */
const slots = (state: BarsState) => Math.min(MOMENTUM_TOP_N, state.hello.caps.max_open_positions, state.hello.caps.max_orders_per_bar);

/** The top n symbols by trailing return as of batch `seq`, best first (exact cross-multiplied compare). */
function target(state: BarsState, seq: number): string[] {
  const ranked: { symbol: string; now: bigint; then: bigint }[] = [];
  for (const { symbol } of state.hello.symbols) {
    const closes = history.get(symbol)!;
    const now = closes[seq];
    const then = closes[seq - LOOKBACK_BARS];
    if (now !== null && now !== undefined && then !== null && then !== undefined) ranked.push({ symbol, now, then });
  }
  ranked.sort((a, b) => {
    const l = a.now * b.then;
    const r = b.now * a.then;
    return l > r ? -1 : l < r ? 1 : 0;
  });
  return ranked.slice(0, slots(state)).map((x) => x.symbol);
}

/** Full exits for held symbols whose close fell TRAIL_STOP_BPS below the high close since entry. */
function trailingSells(state: BarsState): { symbol: string; qty: bigint }[] {
  const out: { symbol: string; qty: bigint }[] = [];
  for (const [symbol, p] of state.positions) {
    const close = state.close(symbol);
    let high = highWater.get(symbol);
    if (high === undefined) high = close ?? 0n;
    else if (close !== null && close > high) high = close;
    highWater.set(symbol, high);
    if (close !== null && high > 0n && close * BPS < high * (BPS - TRAIL_STOP_BPS)) out.push({ symbol, qty: p.qty });
  }
  return out;
}

function noteEntry(state: BarsState, symbols: string[]): void {
  for (const symbol of symbols) {
    const close = state.close(symbol);
    if (close !== null) highWater.set(symbol, close);
  }
}

/** Even cash split over the incoming symbols, each capped by caps.max_weight_bps of equity. */
function buys(state: BarsState, symbols: readonly string[]): BuyInput[] {
  const { caps, fees } = state.hello;
  const room = slots(state) - state.positions.size;
  const coming = symbols.filter((s) => !state.positions.has(s) && state.close(s) !== null).slice(0, room > 0 ? room : 0);
  if (coming.length === 0) return [];
  const even = state.cash / BigInt(coming.length);
  const byWeight = (BigInt(caps.max_weight_bps) * state.equity) / BPS;
  const slice = even < byWeight ? even : byWeight;
  if (slice === 0n || slice < BigInt(fees.min_notional_quote_units)) return [];
  return coming.map((symbol) => ({ side: 'buy', symbol, notional_quote_units: slice, max_slippage_bps: MAX_SLIPPAGE_BPS }));
}

/** Guard: exit 0 cleanly on empty or invalid stdin before the vendor bar loop ever runs. */
let stdin = '';
try {
  stdin = readFileSync('/dev/stdin', 'utf8');
} catch {
  process.exit(0);
}
if (!stdin.trim()) process.exit(0);
for (const line of stdin.split('\n')) {
  if (line.trim() === '') continue;
  try {
    JSON.parse(line);
  } catch {
    process.exit(0);
  }
  break;
}

await runBars(
  {
    onHello(state) {
      nextRebalance = Math.max(LOOKBACK_BARS, state.warmupBars);
    },
  onBatch(state, batch) {
    for (const { symbol } of state.hello.symbols) {
      const closes = history.get(symbol) ?? [];
      closes.push(state.close(symbol));
      history.set(symbol, closes);
    }
    const stops = trailingSells(state);
    if (stops.length > 0) {
      for (const { symbol } of stops) highWater.delete(symbol);
      return stops.map((s) => ({ side: 'sell', symbol: s.symbol, qty: s.qty, max_slippage_bps: MAX_SLIPPAGE_BPS }));
    }
    if (entering !== null) {
      const orders = buys(state, entering);
      noteEntry(state, orders.map((o) => o.symbol));
      entering = null;
      return orders;
    }
    if (batch.seq < nextRebalance) return [];
    nextRebalance = batch.seq + LOOKBACK_BARS;
    const want = target(state, batch.seq);
    const sells: OrderInput[] = [];
    for (const [symbol, p] of state.positions) {
      if (!want.includes(symbol)) {
        sells.push({ side: 'sell', symbol, qty: p.qty, max_slippage_bps: MAX_SLIPPAGE_BPS });
        highWater.delete(symbol);
      }
    }
    if (sells.length > 0) {
      entering = want;
      return sells;
    }
    const orders = buys(state, want);
    noteEntry(state, orders.map((o) => o.symbol));
    return orders;
  },
  },
  { input: Readable.from([stdin]) }
);
