/*
  TRIDENT Dashboard (BOT 1:1 front-end replica)
  - NO trading, only Binance public market data
  - Pipeline (same shape as your BOT):
    1) exchangeInfo -> tradable symbols
    2) ticker/24h -> pick Top Universe by (quoteVol * rangePct)
    3) bookTicker + premiumIndex -> fast micro/anom features
    4) preselect -> top N for deep enrichment
    5) deep enrichment -> OI / Funding / Klines(EMA/ATR/HTF) / VOL60M / PB gate / cooldown & no-flip state
    6) pick Top-K (default 10) -> build Snapshot -> send to Groq (Meta Llama)
  - Journal: records model/prompt/snapshot/raw AI output/parsed result

  Notes:
  - GitHub Pages is static, so all secrets are browser-side. Keep your Groq key private.
  - Binance public endpoints have rate limits; we use caching + concurrency controls.
*/

// ---------------------------
// DOM helpers
// ---------------------------
const $ = (id) => document.getElementById(id);
const fmt = (n, d=2) => (Number.isFinite(n) ? Number(n).toFixed(d) : '-');
const clamp = (x,a,b)=>Math.max(a,Math.min(b,x));
const now = ()=>Date.now();

function tsToLocal(ts){
  try{ return new Date(ts).toLocaleString('zh-TW', { hour12:false }); }
  catch{ return String(ts); }
}

function safeJsonParse(s){
  try{ return { ok:true, value: JSON.parse(s) }; } catch(e){ return { ok:false, error: e?.message || String(e) }; }
}

function sha1(str){
  // tiny SHA-1 (browser) using SubtleCrypto
  const enc = new TextEncoder();
  return crypto.subtle.digest('SHA-1', enc.encode(str)).then(buf=>{
    const arr = Array.from(new Uint8Array(buf));
    return arr.map(b=>b.toString(16).padStart(2,'0')).join('');
  });
}

// ---------------------------
// RingBuffer + Z-score
// ---------------------------
class RingBuffer{
  constructor(max){ this.max=max; this.arr=[]; }
  push(x){
    this.arr.push(x);
    if(this.arr.length>this.max) this.arr.shift();
  }
  get size(){ return this.arr.length; }
  mean(){
    if(!this.arr.length) return 0;
    let s=0; for(const v of this.arr) s+=v;
    return s/this.arr.length;
  }
  std(){
    const n=this.arr.length;
    if(n<2) return 0;
    const m=this.mean();
    let ss=0;
    for(const v of this.arr){ const d=v-m; ss+=d*d; }
    return Math.sqrt(ss/(n-1));
  }
}

function zScoreOf(buf, x){
  const sd = buf.std();
  if(!sd || !Number.isFinite(sd)) return 0;
  return (x - buf.mean()) / sd;
}

// ---------------------------
// Binance endpoints (USD-M Futures)
// ---------------------------
const BASE = 'https://fapi.binance.com';
const EP = {
  exchangeInfo: () => `${BASE}/fapi/v1/exchangeInfo`,
  ticker24h: () => `${BASE}/fapi/v1/ticker/24hr`,
  bookTickerAll: () => `${BASE}/fapi/v1/ticker/bookTicker`,
  premiumIndexAll: () => `${BASE}/fapi/v1/premiumIndex`,
  depth: (symbol, limit=5) => `${BASE}/fapi/v1/depth?symbol=${encodeURIComponent(symbol)}&limit=${limit}`,
  aggTrades: (symbol, limit=200) => `${BASE}/fapi/v1/aggTrades?symbol=${encodeURIComponent(symbol)}&limit=${limit}`,
  klines: (symbol, interval, limit=200) => `${BASE}/fapi/v1/klines?symbol=${encodeURIComponent(symbol)}&interval=${interval}&limit=${limit}`,
  openInterestHist: (symbol, period, limit=30) => `${BASE}/futures/data/openInterestHist?symbol=${encodeURIComponent(symbol)}&period=${encodeURIComponent(period)}&limit=${limit}`,
  fundingRate: (symbol, limit=100) => `${BASE}/fapi/v1/fundingRate?symbol=${encodeURIComponent(symbol)}&limit=${limit}`,
};

async function fetchJson(url, timeoutMs=12000){
  const ctrl = new AbortController();
  const t = setTimeout(()=>ctrl.abort(), timeoutMs);
  try{
    const res = await fetch(url, { signal: ctrl.signal });
    if(!res.ok) throw new Error(`HTTP ${res.status}`);
    return await res.json();
  } finally {
    clearTimeout(t);
  }
}

// ---------------------------
// Concurrency limiter
// ---------------------------
async function mapLimit(items, limit, fn){
  const out = new Array(items.length);
  let idx=0;
  const workers = new Array(limit).fill(0).map(async ()=>{
    while(true){
      const i = idx++;
      if(i>=items.length) return;
      try{ out[i] = await fn(items[i], i); }
      catch(e){ out[i] = { __error:true, item: items[i], error: e?.message||String(e) }; }
    }
  });
  await Promise.all(workers);
  return out;
}

// ---------------------------
// Config + persistence
// ---------------------------
const LS_CFG = 'trident_cfg_v3';
const LS_JOURNAL = 'trident_journal_v3';
const LS_STATE = 'trident_state_v3';

function loadCfg(){
  const raw = localStorage.getItem(LS_CFG);
  const p = raw ? safeJsonParse(raw) : null;
  const v = (p && p.ok && p.value) ? p.value : {};
  return {
    universeSize: Number(v.universeSize ?? 300),
    preselectSize: Number(v.preselectSize ?? 60),
    topK: Number(v.topK ?? 10),
    intervalSec: Number(v.intervalSec ?? 60),
    warmupMin: Number(v.warmupMin ?? 10),
    minReady: Number(v.minReady ?? 60),
    concurrency: Number(v.concurrency ?? 10),

    minConfidence: Number(v.minConfidence ?? 65),
    tierTrend: Number(v.tierTrend ?? 75),
    tierRunner: Number(v.tierRunner ?? 85),

    tradeCooldown: Number(v.tradeCooldown ?? 30),
    noFlipMin: Number(v.noFlipMin ?? 60),

    groqModel: String(v.groqModel ?? 'llama-3.3-70b-versatile'),
    autoAI: Boolean(v.autoAI ?? false),
    promptOverride: String(v.promptOverride ?? ''),
  };
}

function saveCfg(cfg){
  localStorage.setItem(LS_CFG, JSON.stringify(cfg));
}

function loadJournal(){
  const raw = localStorage.getItem(LS_JOURNAL);
  const p = raw ? safeJsonParse(raw) : null;
  return (p && p.ok && Array.isArray(p.value)) ? p.value : [];
}
function saveJournal(arr){ localStorage.setItem(LS_JOURNAL, JSON.stringify(arr)); }

function loadState(){
  const raw = localStorage.getItem(LS_STATE);
  const p = raw ? safeJsonParse(raw) : null;
  return (p && p.ok && p.value) ? p.value : { perSymbol: {} };
}
function saveState(st){ localStorage.setItem(LS_STATE, JSON.stringify(st)); }

// ---------------------------
// UI logging
// ---------------------------
const syslog = [];
function log(line){
  const s = `[${new Date().toLocaleTimeString('zh-TW',{hour12:false})}] ${line}`;
  syslog.unshift(s);
  if(syslog.length>120) syslog.pop();
  $('logBox').textContent = syslog.join('\n');
}

function setRunningUI(on){
  $('runStatus').textContent = on ? '運行中' : '未啟動';
  $('runDot').className = `dot ${on ? 'good':'bad'}`;
  $('startBtn').disabled = on;
  $('stopBtn').disabled = !on;
}

// ---------------------------
// Tabs
// ---------------------------
function initTabs(){
  // left tabs
  document.querySelectorAll('.tab[data-tab]').forEach(btn=>{
    btn.addEventListener('click', ()=>{
      const parent = btn.parentElement;
      parent.querySelectorAll('.tab[data-tab]').forEach(b=>b.classList.remove('active'));
      btn.classList.add('active');

      const card = btn.closest('.card');
      const tabId = btn.getAttribute('data-tab');
      // within the same card: hide all nodes with id starting tab-
      card.querySelectorAll('[id^="tab-"]').forEach(el=>{
        // only those inside this card
        if(el.closest('.card')===card) el.classList.add('hidden');
      });
      const target = card.querySelector(`#${tabId}`);
      if(target) target.classList.remove('hidden');
    });
  });
}

// ---------------------------
// BOT-like ANOMALY / MICROSTRUCTURE
// ---------------------------
const ANOM_Z_WINDOW = 120;
const MICRO_DEPTH_LEVELS = 5;
const MICRO_DEPTH_SPEED_WINDOW_MS = 60_000; // emulate 1m thinning check

// per symbol windows
const anomWinBySymbol = new Map();
const microDepthBySymbol = new Map();
const cvdBySymbol = new Map();

function getAnomWin(sym){
  let w = anomWinBySymbol.get(sym);
  if(!w){
    w = {
      spread: new RingBuffer(ANOM_Z_WINDOW),
      liq: new RingBuffer(ANOM_Z_WINDOW),
      imb: new RingBuffer(ANOM_Z_WINDOW),
      dis: new RingBuffer(ANOM_Z_WINDOW),
      vacuum: new RingBuffer(ANOM_Z_WINDOW),
      cvd: new RingBuffer(ANOM_Z_WINDOW),
    };
    anomWinBySymbol.set(sym, w);
  }
  return w;
}

function computeFromDepth(sym, depth){
  // depth: {bids:[[p,q],...], asks:[[p,q],...]}
  const bidSum = (depth?.bids||[]).slice(0,MICRO_DEPTH_LEVELS).reduce((s,x)=>s+Number(x[1]||0),0);
  const askSum = (depth?.asks||[]).slice(0,MICRO_DEPTH_LEVELS).reduce((s,x)=>s+Number(x[1]||0),0);
  const ts = now();
  const prev = microDepthBySymbol.get(sym);
  const cur = { ts, bidSum, askSum, prev };
  microDepthBySymbol.set(sym, cur);
  return cur;
}

function computeFromAggTrades(sym, trades){
  // approximate last ~1m based on timestamp span
  const ts = now();
  let buy=0, sell=0;
  for(const t of (trades||[])){
    const q = Number(t.q||0);
    if(!Number.isFinite(q)) continue;
    // m=true => buyer is maker => aggressive sell
    if(t.m) sell += q; else buy += q;
  }
  const cvd = buy - sell;
  cvdBySymbol.set(sym, { ts, buy1m: buy, sell1m: sell, cvd1m: cvd });
  return cvdBySymbol.get(sym);
}

function computeAnomalyForSymbol(sym, book, mark){
  const ts = now();
  if(!book || !Number.isFinite(book.mid)) return { score:0, flags:[], bias:'NEUTRAL', biasStrength:0, details:{}, ts };

  const spreadPct = Number(book.spreadPct||0);
  const liqTop = Number((book.bidQty||0)+(book.askQty||0));
  const imb = liqTop>0 ? ((book.bidQty||0)-(book.askQty||0))/liqTop : 0;

  const m = Number(mark?.markPrice||NaN);
  const dis = (Number.isFinite(m) && book.mid>0) ? Math.abs(m-book.mid)/book.mid : 0;

  const w = getAnomWin(sym);
  w.spread.push(spreadPct);
  w.liq.push(liqTop);
  w.imb.push(imb);
  w.dis.push(dis);

  const spreadZ = Math.abs(zScoreOf(w.spread, spreadPct));
  const liqZ = Math.abs(zScoreOf(w.liq, liqTop));
  const disZ = Math.abs(zScoreOf(w.dis, dis));

  // depth vacuum
  const d = microDepthBySymbol.get(sym);
  let bidSum=null, askSum=null, depthSum=null;
  let depthDropPct=0, bidDropPct=0, askDropPct=0;
  let depthVacuum=false, askVacuum=false, bidVacuum=false;

  if(d && Number.isFinite(d.bidSum) && Number.isFinite(d.askSum)){
    bidSum = d.bidSum;
    askSum = d.askSum;
    depthSum = bidSum + askSum;
    if(d.prev && (ts - d.prev.ts) <= MICRO_DEPTH_SPEED_WINDOW_MS){
      const prevBid = Number(d.prev.bidSum);
      const prevAsk = Number(d.prev.askSum);
      const prevSum = prevBid + prevAsk;
      if(prevSum>0) depthDropPct = (prevSum - depthSum) / prevSum;
      if(prevBid>0) bidDropPct = (prevBid - bidSum) / prevBid;
      if(prevAsk>0) askDropPct = (prevAsk - askSum) / prevAsk;
      askVacuum = askDropPct >= 0.55;
      bidVacuum = bidDropPct >= 0.55;
      depthVacuum = depthDropPct >= 0.50;
    }
  }

  // CVD
  const c = cvdBySymbol.get(sym);
  const cvd1m = Number(c?.cvd1m||0);
  const buy1m = Number(c?.buy1m||0);
  const sell1m = Number(c?.sell1m||0);
  const tot1m = buy1m + sell1m;
  const cvdNorm = tot1m>0 ? (cvd1m/tot1m) : 0;

  const pressureRaw = (imb*0.9) + (cvdNorm*1.1) + (askVacuum?0.8:0) - (bidVacuum?0.8:0);
  const bias = pressureRaw>0.35 ? 'UP' : (pressureRaw<-0.35 ? 'DOWN' : 'NEUTRAL');
  const biasStrength = Math.max(0, Math.min(100, Math.round(Math.abs(pressureRaw)*100)));

  const prevImb = (w.imb.size>=2) ? w.imb.arr[w.imb.arr.length-2] : 0;
  const imbFlip = (prevImb>0.4 && imb<-0.4) || (prevImb<-0.4 && imb>0.4);

  const flags=[];
  if(spreadZ>=3) flags.push('SPREAD_SHOCK');
  if(liqZ>=3) flags.push('TOP_LIQ_SHOCK');
  if(disZ>=3) flags.push('MARK_DISLOC');
  if(imbFlip) flags.push('IMB_FLIP');
  if(depthVacuum) flags.push('DEPTH_VACUUM');
  if(askVacuum) flags.push('ASK_VACUUM');
  if(bidVacuum) flags.push('BID_VACUUM');

  let score=0;
  score += Math.min(30, spreadZ*8);
  score += Math.min(25, liqZ*6);
  score += Math.min(20, disZ*7);
  score += imbFlip ? 10 : 0;
  score += depthVacuum ? 20 : 0;
  const cvdAbs = Math.abs(cvd1m);
  const cvdBoost = tot1m>0 ? Math.min(10, (cvdAbs/tot1m)*30) : 0;
  score += cvdBoost;
  score = Math.max(0, Math.min(100, Math.round(score)));

  // z for vacuum/cvd (for ranking display)
  w.vacuum.push(depthDropPct);
  w.cvd.push(cvdNorm);
  const vacuumZ = Math.abs(zScoreOf(w.vacuum, depthDropPct));
  const cvdZ = Math.abs(zScoreOf(w.cvd, cvdNorm));

  const details = {
    spreadPct,
    spreadZ: Number(spreadZ.toFixed(2)),
    liqTop,
    liqZ: Number(liqZ.toFixed(2)),
    imb: Number(imb.toFixed(3)),
    imbFlip: imbFlip?1:0,
    markDis: dis,
    markDisZ: Number(disZ.toFixed(2)),
    bidSum,
    askSum,
    depthSum,
    depthDropPct: Number(depthDropPct.toFixed(3)),
    bidDropPct: Number(bidDropPct.toFixed(3)),
    askDropPct: Number(askDropPct.toFixed(3)),
    askVacuum: askVacuum?1:0,
    bidVacuum: bidVacuum?1:0,
    vacuumZ: Number(vacuumZ.toFixed(2)),
    cvd1m,
    cvdNorm: Number(cvdNorm.toFixed(3)),
    cvdZ: Number(cvdZ.toFixed(2)),
  };

  return { score, flags, bias, biasStrength, details, ts };
}

// ---------------------------
// Technicals helpers (EMA/ATR)
// ---------------------------
function ema(series, period){
  // series: number[]
  const k = 2/(period+1);
  let e = null;
  const out=[];
  for(const v of series){
    if(!Number.isFinite(v)) { out.push(e??NaN); continue; }
    if(e===null) e=v;
    else e = v*k + e*(1-k);
    out.push(e);
  }
  return out;
}

function atr(highs, lows, closes, period=14){
  const tr=[];
  for(let i=0;i<closes.length;i++){
    if(i===0){ tr.push(highs[i]-lows[i]); continue; }
    const hl = highs[i]-lows[i];
    const hc = Math.abs(highs[i]-closes[i-1]);
    const lc = Math.abs(lows[i]-closes[i-1]);
    tr.push(Math.max(hl,hc,lc));
  }
  const a = ema(tr, period); // Wilder is SMA then RMA; EMA is close enough for gating; matches BOT-style "ATR + structure" intent
  return a;
}

function slopeAndAccel(emaSeries){
  const n=emaSeries.length;
  if(n<3) return { slope:0, accel:0 };
  const s1 = emaSeries[n-1] - emaSeries[n-2];
  const s0 = emaSeries[n-2] - emaSeries[n-3];
  return { slope:s1, accel:(s1-s0) };
}

// ---------------------------
// OI / Funding / VOL caches (browser)
// ---------------------------
const cache = new Map();
function cacheGet(key, ttlMs){
  const v = cache.get(key);
  if(!v) return null;
  if(now()-v.ts > ttlMs) return null;
  return v.value;
}
function cacheSet(key, value){ cache.set(key, { ts: now(), value }); }

async function fetchKlines(symbol, interval, limit){
  const key = `kl|${symbol}|${interval}|${limit}`;
  const hit = cacheGet(key, 30_000);
  if(hit) return hit;
  const v = await fetchJson(EP.klines(symbol, interval, limit));
  cacheSet(key, v);
  return v;
}

async function fetchOIHist(symbol, period, limit){
  const key = `oi|${symbol}|${period}|${limit}`;
  const hit = cacheGet(key, 60_000);
  if(hit) return hit;
  const arr = await fetchJson(EP.openInterestHist(symbol, period, limit));
  cacheSet(key, arr);
  return arr;
}

async function fetchFundingHist(symbol, limit){
  const key = `fund|${symbol}|${limit}`;
  const hit = cacheGet(key, 120_000);
  if(hit) return hit;
  const arr = await fetchJson(EP.fundingRate(symbol, limit));
  cacheSet(key, arr);
  return arr;
}

async function computeOI(symbol){
  // replicate BOT's derived: change over 15m/1h/4h/1d using openInterestHist
  const periods = [
    ['15m','15m', 30],
    ['1h','1h', 30],
    ['4h','4h', 30],
    ['1d','1d', 30],
  ];
  const out={};
  for(const [k, period, limit] of periods){
    const arr = await fetchOIHist(symbol, period, limit);
    if(!Array.isArray(arr) || arr.length<4){ out[k]=null; continue; }
    const series = arr.map(x=>Number(x.sumOpenInterest)).filter(v=>Number.isFinite(v) && v>=0);
    if(series.length<4){ out[k]=null; continue; }
    const last = series[series.length-1];
    const prev = series[0];
    const chg = prev>0 ? (last-prev)/prev : 0;
    out[k] = { last, prev, chgPct: chg*100 };
  }
  return {
    OI15m: out['15m']?.chgPct ?? null,
    OI1h: out['1h']?.chgPct ?? null,
    OI4h: out['4h']?.chgPct ?? null,
    OI1d: out['1d']?.chgPct ?? null,
  };
}

async function computeFunding(symbol, premiumIndexRow){
  // FUND8H from premiumIndex lastFundingRate (approx), FUND10M derived from funding history slope, FUND_ACC from 3-sample accel
  const lastFundingRate = Number(premiumIndexRow?.lastFundingRate ?? NaN);
  const mark = Number(premiumIndexRow?.markPrice ?? NaN);
  const fundReady = Number.isFinite(lastFundingRate) ? 1 : 0;

  let fund8h = Number.isFinite(lastFundingRate) ? (lastFundingRate*100) : null;
  let fund10m = null;
  let fundAcc = null;

  try{
    const hist = await fetchFundingHist(symbol, 20);
    if(Array.isArray(hist) && hist.length>=3){
      const rates = hist.slice(-6).map(x=>Number(x.fundingRate)).filter(Number.isFinite);
      if(rates.length>=3){
        const r1 = rates[rates.length-1];
        const r0 = rates[rates.length-2];
        // not truly 10m, but local delta proxy (BOT uses finer in some builds)
        fund10m = (r1-r0)*100;
        const r_2 = rates[rates.length-3];
        fundAcc = ((r1-r0) - (r0-r_2))*100;
      }
    }
  } catch {
    // ignore
  }

  return {
    FUND_READY: fundReady,
    FUND8H: fund8h,
    FUND10M: fund10m,
    FUND_ACC: fundAcc,
    mark,
  };
}

async function computeHTF(symbol){
  // EMA(7/25/99/200/300) on 15m/1h/4h/1d; we return compact status string like BOT would do
  const intervals = [
    ['15m','15m', 250],
    ['1h','1h', 250],
    ['4h','4h', 250],
    ['1d','1d', 200],
  ];
  const out={};
  for(const [key, interval, limit] of intervals){
    const kl = await fetchKlines(symbol, interval, limit);
    if(!Array.isArray(kl) || kl.length<120){ out[key] = null; continue; }
    const closes = kl.map(k=>Number(k[4]));
    const highs = kl.map(k=>Number(k[2]));
    const lows  = kl.map(k=>Number(k[3]));
    const ema7 = ema(closes,7);
    const ema25 = ema(closes,25);
    const ema99 = ema(closes,99);
    const ema200 = ema(closes,200);
    const ema300 = ema(closes,300);

    const lastClose = closes[closes.length-1];
    const last99 = ema99[ema99.length-1];
    const { slope, accel } = slopeAndAccel(ema99);

    const pos = (lastClose>last99) ? 'ABOVE' : 'BELOW';
    const slopeDir = slope>0 ? 'UP' : (slope<0 ? 'DOWN' : 'FLAT');
    const accelDir = accel>0 ? 'ACCEL' : (accel<0 ? 'DECEL' : 'NEUT');

    // macro alignment
    const macro = (lastClose>ema200[ema200.length-1] && lastClose>ema300[ema300.length-1]) ? 'MACRO_BULL'
               : (lastClose<ema200[ema200.length-1] && lastClose<ema300[ema300.length-1]) ? 'MACRO_BEAR'
               : 'MACRO_MIX';

    // ATR for SL/pullback
    const atr14 = atr(highs,lows,closes,14);

    out[key] = {
      lastClose,
      ema7: ema7[ema7.length-1],
      ema25: ema25[ema25.length-1],
      ema99: last99,
      ema200: ema200[ema200.length-1],
      ema300: ema300[ema300.length-1],
      slope,
      accel,
      atr: atr14[atr14.length-1],
      status: `${pos}_${slopeDir}_${accelDir}_${macro}`,
    };
  }
  return {
    HTF15m: out['15m']?.status ?? null,
    HTF1h: out['1h']?.status ?? null,
    HTF4h: out['4h']?.status ?? null,
    HTF1d: out['1d']?.status ?? null,
    _raw: out,
  };
}

async function computeVOL60M(symbol){
  // use 1m klines last 60 bars volume sum and compare to previous 60 avg
  const kl = await fetchKlines(symbol, '1m', 180);
  if(!Array.isArray(kl) || kl.length<120) return null;
  const vols = kl.map(k=>Number(k[5])).filter(Number.isFinite);
  if(vols.length<120) return null;
  const last60 = vols.slice(-60).reduce((s,v)=>s+v,0);
  const prev60 = vols.slice(-120,-60).reduce((s,v)=>s+v,0);
  const ratio = prev60>0 ? (last60/prev60) : null;
  return { last60, prev60, ratio };
}

// ---------------------------
// PB Gate + SL_FINAL (ported intent)
// ---------------------------
// From BOT defaults
const PULLBACK_LOOKBACK_1M_DEFAULT = 8;
const PULLBACK_EPS_DEFAULT = 0.0003;
const PB_POS_LIMIT_LONG_DEFAULT = 0.97;
const PB_RECLAIM_FRAC_LONG_DEFAULT = 0.45;

async function pullbackGate1m(symbol, side){
  // Mirror of BOT's pullback gate idea: use last N 1m candles, check position in range + reclaim
  const cfg = getCfg();
  const lookback = PULLBACK_LOOKBACK_1M_DEFAULT;
  const eps = PULLBACK_EPS_DEFAULT;
  const posLimitLong = PB_POS_LIMIT_LONG_DEFAULT;
  const reclaimFracLong = PB_RECLAIM_FRAC_LONG_DEFAULT;

  const kl = await fetchKlines(symbol, '1m', Math.max(20, lookback+4));
  if(!Array.isArray(kl) || kl.length<lookback+4) return { ok:false, why:'PB:kl_too_small' };

  const recent = kl.slice(-lookback);
  const highs = recent.map(k=>Number(k[2]));
  const lows  = recent.map(k=>Number(k[3]));
  const closes= recent.map(k=>Number(k[4]));
  const hi = Math.max(...highs);
  const lo = Math.min(...lows);
  const last = closes[closes.length-1];
  if(!(hi>0 && lo>0 && hi>lo)) return { ok:false, why:'PB:bad_range' };

  const pos = (last - lo) / Math.max(eps, (hi - lo)); // 0..1

  if(side==='LONG'){
    // if price is too close to top (pos high), require reclaim fraction logic
    if(pos >= posLimitLong){
      // reclaim check: last close above (lo + reclaimFrac*(hi-lo))
      const reclaim = lo + reclaimFracLong*(hi-lo);
      const ok = last >= reclaim;
      return { ok, why: ok ? 'PB:ok_reclaim' : `PB:overext pos=${pos.toFixed(2)}` };
    }
    return { ok:true, why:'PB:ok' };
  } else {
    // SHORT mirrored
    const posLimitShort = 1 - posLimitLong;
    const reclaimFracShort = 1 - reclaimFracLong;
    if(pos <= posLimitShort){
      const reclaim = lo + reclaimFracShort*(hi-lo);
      const ok = last <= reclaim;
      return { ok, why: ok ? 'PB:ok_reclaim' : `PB:overext pos=${pos.toFixed(2)}` };
    }
    return { ok:true, why:'PB:ok' };
  }
}

function computeSLFinal(side, entry, htf15m){
  // approximate BOT SL: entry +/- k*ATR (15m) with structural clamp to EMA99
  const atrK = 1.6;
  const atrv = Number(htf15m?.atr ?? NaN);
  const ema99 = Number(htf15m?.ema99 ?? NaN);
  if(!Number.isFinite(entry) || !Number.isFinite(atrv) || atrv<=0) return null;
  if(side==='LONG'){
    let sl = entry - atrK*atrv;
    if(Number.isFinite(ema99)) sl = Math.min(sl, ema99 - 0.25*atrv);
    return sl;
  } else {
    let sl = entry + atrK*atrv;
    if(Number.isFinite(ema99)) sl = Math.max(sl, ema99 + 0.25*atrv);
    return sl;
  }
}

// ---------------------------
// State machine (cooldown / no-flip) — stored locally
// ---------------------------
function getSymState(symbol){
  const st = loadState();
  if(!st.perSymbol) st.perSymbol = {};
  if(!st.perSymbol[symbol]) st.perSymbol[symbol] = { lastSide:null, lastTs:0 };
  return st.perSymbol[symbol];
}

function setSymState(symbol, patch){
  const st = loadState();
  if(!st.perSymbol) st.perSymbol = {};
  const cur = st.perSymbol[symbol] || { lastSide:null, lastTs:0 };
  st.perSymbol[symbol] = { ...cur, ...patch };
  saveState(st);
}

function cooldownOk(symbol, tradeCooldownMin){
  const s = getSymState(symbol);
  if(!s.lastTs) return 1;
  return (now() - s.lastTs) >= tradeCooldownMin*60_000 ? 1 : 0;
}

function noFlipOk(symbol, side, noFlipMin){
  const s = getSymState(symbol);
  if(!s.lastSide || !s.lastTs) return 1;
  if(s.lastSide === side) return 1;
  return (now() - s.lastTs) >= noFlipMin*60_000 ? 1 : 0;
}

// ---------------------------
// Snapshot builder (fills your strict prompt keys)
// ---------------------------
function modeFromConfidence(conf, cfg){
  if(conf >= cfg.tierRunner) return 'runner';
  if(conf >= cfg.tierTrend) return 'trend';
  return 'normal';
}

function roundMaybe(x, d=4){
  return Number.isFinite(x) ? Number(Number(x).toFixed(d)) : null;
}

async function buildSymbolDecision(symbol, side, base, enrich, cfg){
  // base: anom fields, mark, mid
  // enrich: OI/FUND/HTF/VOL/PB/SL

  // Hard controls
  const pb = enrich.PB_OK;
  const cd = enrich.COOLDOWN_OK;
  const nf = enrich.NO_FLIP_OK;
  const fundReady = enrich.FUND_READY;

  // minimal RR/EV placeholders (since no actual execution)
  const entry = base.mid;
  const sl = side==='LONG' ? enrich.SL_FINAL_LONG : enrich.SL_FINAL_SHORT;
  const tp = null; // your bot would compute; we leave 0 for schema but reason includes WHY_NOW

  const rr = (Number.isFinite(entry) && Number.isFinite(sl) && sl!==entry) ? (Math.abs(entry - (tp??entry)) / Math.abs(entry-sl)) : null;

  // confidence proxy: combine structural + micro + alignment
  let conf = 50;
  // micro
  conf += clamp(base.anomScore*0.25, 0, 20);
  // funding crowding reduces if against
  if(Number.isFinite(enrich.FUND8H)){
    const fr = enrich.FUND8H;
    if(side==='LONG' && fr>0.05) conf -= 6;
    if(side==='SHORT' && fr<-0.05) conf -= 6;
  }
  // HTF alignment boosts
  const h15 = enrich.HTF15m||'';
  const h1 = enrich.HTF1h||'';
  const slopeUp = h15.includes('ABOVE_UP') || h1.includes('ABOVE_UP');
  const slopeDn = h15.includes('BELOW_DOWN') || h1.includes('BELOW_DOWN');
  if(side==='LONG' && slopeUp) conf += 10;
  if(side==='SHORT' && slopeDn) conf += 10;

  // anom bias
  if(side==='LONG' && base.bias==='UP') conf += 6;
  if(side==='SHORT' && base.bias==='DOWN') conf += 6;
  if(side==='LONG' && base.bias==='DOWN') conf -= 4;
  if(side==='SHORT' && base.bias==='UP') conf -= 4;

  // volume expansion
  if(Number.isFinite(enrich.VOL60M_ratio)){
    if(enrich.VOL60M_ratio>=1.2) conf += 6;
    if(enrich.VOL60M_ratio<=0.8) conf -= 3;
  }

  // gates
  if(!pb) conf = Math.min(conf, 20);
  if(!fundReady) conf = Math.min(conf, 25);
  if(!cd || !nf) conf = Math.min(conf, 30);

  conf = Math.round(clamp(conf, 0, 100));
  const mode = modeFromConfidence(conf, cfg);

  const ok = (pb===1 && fundReady===1 && cd===1 && nf===1 && conf>=cfg.minConfidence);

  // Build single-line reason EXACT keys
  const reason =
    `SIDE=${side} | PB_OK=${pb} | COOLDOWN_OK=${cd} | NO_FLIP_OK=${nf} | RR=${roundMaybe(rr,2) ?? 'NA'} | EV=${'NA'} | `+
    `OI15m=${roundMaybe(enrich.OI15m,2) ?? 'NA'} | OI1h=${roundMaybe(enrich.OI1h,2) ?? 'NA'} | OI4h=${roundMaybe(enrich.OI4h,2) ?? 'NA'} | OI1d=${roundMaybe(enrich.OI1d,2) ?? 'NA'} | `+
    `FUND_READY=${fundReady} | FUND8H=${roundMaybe(enrich.FUND8H,4) ?? 'NA'} | FUND10M=${roundMaybe(enrich.FUND10M,4) ?? 'NA'} | FUND_ACC=${roundMaybe(enrich.FUND_ACC,4) ?? 'NA'} | `+
    `HTF15m=${enrich.HTF15m ?? 'NA'} | HTF1h=${enrich.HTF1h ?? 'NA'} | HTF4h=${enrich.HTF4h ?? 'NA'} | HTF1d=${enrich.HTF1d ?? 'NA'} | `+
    `VOL60M=${roundMaybe(enrich.VOL60M_ratio,2) ?? 'NA'} | ANOM=${base.anomScore} | IGNITION=${base.ignition} | WHY_NOW=${enrich.WHY_NOW}`;

  return {
    ok,
    trade: {
      symbol,
      side,
      entry: Number.isFinite(entry) ? entry : 0,
      sl: Number.isFinite(sl) ? sl : 0,
      tp: 0,
      leverage: 0,
      confidence: conf,
      mode,
      rr: Number.isFinite(rr) ? rr : 0,
      reason,
    }
  };
}

async function buildSnapshot(top10, bookMap, markMap){
  const cfg = getCfg();
  const snap = {
    meta: {
      ts: now(),
      universeSize: cfg.universeSize,
      preselectSize: cfg.preselectSize,
      topK: cfg.topK,
      cycleId: currentCycleId,
      warmup: warmupActive ? 1 : 0,
    },
    symbols: []
  };

  const conc = cfg.concurrency;
  const rows = await mapLimit(top10, conc, async (row)=>{
    const symbol = row.symbol;
    const book = bookMap.get(symbol);
    const mark = markMap.get(symbol);

    // OI / FUND / HTF / VOL
    const [oi, htf, vol] = await Promise.all([
      computeOI(symbol),
      computeHTF(symbol),
      computeVOL60M(symbol),
    ]);
    const fund = await computeFunding(symbol, mark);

    // PB gate (both sides)
    const [pbL, pbS] = await Promise.all([
      pullbackGate1m(symbol,'LONG'),
      pullbackGate1m(symbol,'SHORT'),
    ]);

    // SL_FINAL
    const h15 = htf._raw?.['15m'];
    const entryRef = Number(book?.mid ?? NaN);
    const slLong = computeSLFinal('LONG', entryRef, h15);
    const slShort = computeSLFinal('SHORT', entryRef, h15);

    const cdOk = cooldownOk(symbol, cfg.tradeCooldown);
    // no flip is side-aware; we compute later per side. Here store base.

    const whyNow = `micro=${row.bias}/${row.biasStrength} anom=${row.anomScore} flags=${row.flags.join(',')||'none'}`;

    return {
      symbol,
      price: Number(book?.mid ?? NaN),
      spread_pct: Number(book?.spreadPct ?? NaN),
      mark_price: Number(mark?.markPrice ?? NaN),
      mark_disloc_pct: (Number.isFinite(mark?.markPrice) && Number.isFinite(book?.mid) && book.mid>0) ? (Math.abs(mark.markPrice-book.mid)/book.mid)*100 : null,

      // anom/micro
      ANOM: row.anomScore,
      ANOM_FLAGS: row.flags,
      ANOM_BIAS: row.bias,
      ANOM_BIAS_STRENGTH: row.biasStrength,
      spreadZ: row.spreadZ,
      disZ: row.disZ,
      liqZ: row.liqZ,
      vacuumZ: row.vacuumZ,
      cvdZ: row.cvdZ,
      IGNITION: row.ignition,

      // risk controls
      COOLDOWN_OK: cdOk,
      PB_OK_LONG: pbL.ok ? 1 : 0,
      PB_OK_SHORT: pbS.ok ? 1 : 0,

      // funding
      FUND_READY: fund.FUND_READY,
      FUND8H: fund.FUND8H,
      FUND10M: fund.FUND10M,
      FUND_ACC: fund.FUND_ACC,

      // OI
      OI15m: oi.OI15m,
      OI1h: oi.OI1h,
      OI4h: oi.OI4h,
      OI1d: oi.OI1d,

      // HTF
      HTF15m: htf.HTF15m,
      HTF1h: htf.HTF1h,
      HTF4h: htf.HTF4h,
      HTF1d: htf.HTF1d,

      // VOL
      VOL60M_ratio: vol?.ratio ?? null,

      // SL
      SL_FINAL_LONG: slLong,
      SL_FINAL_SHORT: slShort,

      WHY_NOW: whyNow,
    };
  });

  snap.symbols = rows;
  lastSnapshot = snap;
  $('snapshotBox').textContent = JSON.stringify(snap, null, 2);
  return snap;
}

// ---------------------------
// Groq AI call
// ---------------------------
async function callGroq(model, apiKey, systemPrompt, userContent){
  const url = 'https://api.groq.com/openai/v1/chat/completions';
  const body = {
    model,
    temperature: 0.2,
    messages: [
      { role:'system', content: systemPrompt },
      { role:'user', content: userContent },
    ]
  };
  const t0 = now();
  const res = await fetch(url, {
    method:'POST',
    headers:{
      'Content-Type':'application/json',
      'Authorization':`Bearer ${apiKey}`
    },
    body: JSON.stringify(body)
  });
  const dt = now()-t0;
  const txt = await res.text();
  if(!res.ok) throw new Error(`Groq HTTP ${res.status}: ${txt.slice(0,200)}`);
  const parsed = safeJsonParse(txt);
  if(!parsed.ok) throw new Error(`Groq JSON parse fail: ${parsed.error}`);
  const msg = parsed.value?.choices?.[0]?.message?.content ?? '';
  return { raw: txt, content: msg, latencyMs: dt, meta: parsed.value };
}

// ---------------------------
// Default prompt (BOT-style strict JSON)
// ---------------------------
const DEFAULT_PROMPT = `You are a trading decision engine. Output STRICT JSON only. No markdown. No extra text.

You may output ZERO trades.

Only act on symbols provided in Snapshot.

────────────────────────────
TRADE DIRECTIONS
────────────────────────────

- LONG and SHORT fully allowed.
- No directional bias.
- Evaluate both sides symmetrically.
- Trend initiation can be UP or DOWN.
- Choose the side with stronger structural probability.

────────────────────────────
PRIMARY OBJECTIVE
────────────────────────────

Detect structural rotation, continuation, or regime shift
likely to DECLARE DIRECTION within 60 minutes.

The 60-minute condition applies to confirmation of structure,
NOT to TP timing.

If higher timeframe expansion begins,
holding period is not limited to 60 minutes.

Focus on probability of expansion,
not fixed short-term targets.

Win probability remains primary,
but moderate-conviction setups are allowed.

────────────────────────────
HARD RISK CONTROLS
────────────────────────────

- PB_OK must be 1.
- FUND_READY must be 1.
- Use SL_FINAL_LONG or SL_FINAL_SHORT.

────────────────────────────
CONFIDENCE & MODE
────────────────────────────

- confidence integer 0–100.
- confidence >= ${'${MIN_CONFIDENCE}'}.

Mode tiers:
${'${MIN_CONFIDENCE}'}..${'${CONF_TIER_TREND_MIN}'}-1 → "normal"
${'${CONF_TIER_TREND_MIN}'}..${'${CONF_TIER_RUNNER_MIN}'}-1 → "trend"
>=${'${CONF_TIER_RUNNER_MIN}'} → "runner"

────────────────────────────
FORMAT ENFORCEMENT (HARD)
────────────────────────────

- Output STRICT JSON only. No prose outside JSON.
- For every trade, "reason" MUST be a SINGLE LINE string.
- "reason" MUST START with "SIDE=" (no characters before it).
- Use EXACT keys and EXACT capitalization as listed below.
- No extra spaces around "=" (e.g., "SIDE=LONG", NOT "SIDE = LONG").
- Separate each key-value pair by " | " exactly.
- If you cannot include EVERY key exactly, output {"trades":[]}.

MANDATORY REASON CHECKLIST (include all EXACTLY once):
SIDE= | PB_OK= | COOLDOWN_OK= | NO_FLIP_OK= | RR= | EV= | OI15m= | OI1h= | OI4h= | OI1d= | FUND_READY= | FUND8H= | FUND10M= | FUND_ACC= | HTF15m= | HTF1h= | HTF4h= | HTF1d= | VOL60M= | ANOM= | IGNITION= | WHY_NOW=

If no valid setup:
{"trades":[]}

Return JSON with exactly this shape:
{
  "trades": [
    {
      "symbol": "XXXUSDT",
      "side": "LONG",
      "entry": 0,
      "sl": 0,
      "tp": 0,
      "leverage": 0,
      "confidence": 0,
      "mode": "normal",
      "rr": 0,
      "reason": "SIDE=LONG | PB_OK=1 | COOLDOWN_OK=1 | NO_FLIP_OK=1 | RR=... | EV=... | OI15m=... | OI1h=... | OI4h=... | OI1d=... | FUND_READY=1 | FUND8H=... | FUND10M=... | FUND_ACC=... | HTF15m=... | HTF1h=... | HTF4h=... | HTF1d=... | VOL60M=... | ANOM=... | IGNITION=... | WHY_NOW=..."
    }
  ]
}
`;

function applyPromptTemplate(prompt, cfg){
  return prompt
    .replaceAll('${MIN_CONFIDENCE}', String(cfg.minConfidence))
    .replaceAll('${CONF_TIER_TREND_MIN}', String(cfg.tierTrend))
    .replaceAll('${CONF_TIER_RUNNER_MIN}', String(cfg.tierRunner));
}

// ---------------------------
// Scanner core
// ---------------------------
let running=false;
let loopTimer=null;
let countdownTimer=null;
let nextCycleAt=0;
let startedAt=0;
let warmupActive=true;
let currentCycleId='-';
let lastSnapshot=null;

let tradableSymbols=[];
let ticker24hBySymbol=new Map();
let universeSymbols=[];
let lastTop10=[];

function getCfg(){
  const cfg = loadCfg();
  // sanitize
  cfg.universeSize = clamp(cfg.universeSize, 50, 800);
  cfg.preselectSize = clamp(cfg.preselectSize, 20, 200);
  cfg.topK = clamp(cfg.topK, 3, 25);
  cfg.intervalSec = clamp(cfg.intervalSec, 15, 300);
  cfg.warmupMin = clamp(cfg.warmupMin, 0, 30);
  cfg.minReady = clamp(cfg.minReady, 10, 400);
  cfg.concurrency = clamp(cfg.concurrency, 2, 25);
  cfg.minConfidence = clamp(cfg.minConfidence, 0, 100);
  cfg.tierTrend = clamp(cfg.tierTrend, 0, 100);
  cfg.tierRunner = clamp(cfg.tierRunner, 0, 100);
  cfg.tradeCooldown = clamp(cfg.tradeCooldown, 0, 240);
  cfg.noFlipMin = clamp(cfg.noFlipMin, 0, 240);
  return cfg;
}

async function loadExchangeInfo(){
  const ex = await fetchJson(EP.exchangeInfo());
  const syms = (ex?.symbols||[]).filter(s=>{
    const ok = s.contractType==='PERPETUAL' && s.quoteAsset==='USDT' && s.status==='TRADING';
    // avoid BUSD/USDC etc already filtered
    return ok;
  }).map(s=>s.symbol);
  tradableSymbols = syms;
  $('universeTotal').textContent = String(tradableSymbols.length);
  log(`Symbols loaded: ${syms.length}`);
}

async function load24hTickers(){
  const arr = await fetchJson(EP.ticker24h());
  ticker24hBySymbol = new Map();
  for(const t of arr){
    const sym = t.symbol;
    if(!tradableSymbols.includes(sym)) continue;
    const lastPrice = Number(t.lastPrice||0);
    const high = Number(t.highPrice||0);
    const low  = Number(t.lowPrice||0);
    const quoteVol = Number(t.quoteVolume||0);
    ticker24hBySymbol.set(sym, { quoteVol, lastPrice, high, low });
  }
}

function pickTopByVolxRange(n){
  const scored=[];
  for(const sym of tradableSymbols){
    const t = ticker24hBySymbol.get(sym);
    if(!t) continue;
    const { quoteVol, lastPrice, high, low } = t;
    if(!(quoteVol>0 && lastPrice>0 && high>0 && low>0 && high>low)) continue;
    const rangePct = (high-low)/lastPrice;
    scored.push({ sym, score: quoteVol*rangePct });
  }
  scored.sort((a,b)=>b.score-a.score);
  universeSymbols = scored.slice(0,n).map(x=>x.sym);
  $('universeUsed').textContent = String(universeSymbols.length);
  return universeSymbols;
}

function buildBookMap(bookAll){
  const map=new Map();
  for(const b of (bookAll||[])){
    const sym=b.symbol;
    if(!universeSymbols.includes(sym)) continue;
    const bid = Number(b.bidPrice||0);
    const ask = Number(b.askPrice||0);
    const bidQty = Number(b.bidQty||0);
    const askQty = Number(b.askQty||0);
    const mid = (bid>0 && ask>0) ? (bid+ask)/2 : NaN;
    const spreadPct = (mid>0) ? ((ask-bid)/mid)*100 : NaN;
    map.set(sym, { bid, ask, mid, spreadPct, bidQty, askQty, ts: now() });
  }
  return map;
}

function buildMarkMap(premiumAll){
  const map=new Map();
  for(const m of (premiumAll||[])){
    const sym=m.symbol;
    if(!universeSymbols.includes(sym)) continue;
    map.set(sym, {
      markPrice: Number(m.markPrice ?? NaN),
      lastFundingRate: Number(m.lastFundingRate ?? NaN),
      indexPrice: Number(m.indexPrice ?? NaN),
      ts: now(),
    });
  }
  return map;
}

function ignitionFromFlags(flags){
  // BOT-style: ignition when vacuum or disloc + spread shock
  if(flags.includes('DEPTH_VACUUM')) return 1;
  if(flags.includes('MARK_DISLOC') && flags.includes('SPREAD_SHOCK')) return 1;
  return 0;
}

async function enrichMicro(preselect){
  const cfg = getCfg();
  const conc = cfg.concurrency;
  await mapLimit(preselect, conc, async (sym)=>{
    const [d, tr] = await Promise.all([
      fetchJson(EP.depth(sym, MICRO_DEPTH_LEVELS), 9000),
      fetchJson(EP.aggTrades(sym, 200), 9000),
    ]);
    computeFromDepth(sym, d);
    computeFromAggTrades(sym, tr);
  });
}

async function runCycle(){
  const cfg = getCfg();
  currentCycleId = `${new Date().toISOString().slice(11,19)}.${String(Math.floor(Math.random()*900)+100)}`;
  $('lastCycleId').textContent = currentCycleId;

  $('scannerStatus').textContent = '載入市場資料…';

  // refresh ticker list occasionally
  await load24hTickers();
  pickTopByVolxRange(cfg.universeSize);

  const [bookAll, premiumAll] = await Promise.all([
    fetchJson(EP.bookTickerAll(), 12000),
    fetchJson(EP.premiumIndexAll(), 12000),
  ]);
  const bookMap = buildBookMap(bookAll);
  const markMap = buildMarkMap(premiumAll);

  // preScore for universe (fast)
  const scored=[];
  for(const sym of universeSymbols){
    const book = bookMap.get(sym);
    const mark = markMap.get(sym);
    if(!book || !Number.isFinite(book.mid)) continue;

    // update windows with book/mark first (depth/cvd might not exist yet)
    const anom = computeAnomalyForSymbol(sym, book, mark);

    // fast preScore: use anom score + z components (depth/cvd part may be 0 until we enrich)
    const preScore = anom.score;
    scored.push({ sym, preScore, anom });
  }
  scored.sort((a,b)=>b.preScore-a.preScore);
  const preselect = scored.slice(0, cfg.preselectSize).map(x=>x.sym);
  $('preselected').textContent = String(preselect.length);

  $('scannerStatus').textContent = '深度 micro enrich（depth/aggTrades）…';
  await enrichMicro(preselect);

  // final score recompute for preselect and pick topK
  const finals=[];
  for(const sym of preselect){
    const book = bookMap.get(sym);
    const mark = markMap.get(sym);
    if(!book) continue;
    const anom = computeAnomalyForSymbol(sym, book, mark);
    const ign = ignitionFromFlags(anom.flags);
    finals.push({
      symbol: sym,
      score: anom.score,
      anomScore: anom.score,
      bias: anom.bias,
      biasStrength: anom.biasStrength,
      flags: anom.flags,
      ignition: ign,
      spreadZ: anom.details.spreadZ,
      disZ: anom.details.markDisZ,
      liqZ: anom.details.liqZ,
      vacuumZ: anom.details.vacuumZ,
      cvdZ: anom.details.cvdZ,
      spreadPct: anom.details.spreadPct,
      markDisPct: Number.isFinite(anom.details.markDis) ? anom.details.markDis*100 : null,
      mid: book.mid,
    });
  }
  finals.sort((a,b)=>b.score-a.score);
  lastTop10 = finals.slice(0, cfg.topK);
  $('top10Count').textContent = String(lastTop10.length);

  renderTop10(lastTop10);

  // warmup logic
  const warmupMs = cfg.warmupMin*60_000;
  warmupActive = (now() - startedAt) < warmupMs;
  $('warmupState').textContent = warmupActive ? `WARMING (${Math.ceil((warmupMs-(now()-startedAt))/1000)}s)` : 'READY';

  $('lastCycleAt').textContent = tsToLocal(now());
  $('scannerStatus').textContent = `完成 cycle ${currentCycleId}`;

  // Build snapshot (topK) for display + optional AI
  if(lastTop10.length){
    $('scannerStatus').textContent = '組合 Snapshot（OI/Funding/HTF/EMA/VOL/風控）…';
    const snap = await buildSnapshot(lastTop10, bookMap, markMap);
    // show in snapshot tab as well
    $('snapshotBox').textContent = JSON.stringify(snap, null, 2);

    const readyEnough = (preselect.length >= cfg.minReady);
    if(cfg.autoAI && !warmupActive && readyEnough){
      await sendToAI(snap);
    } else {
      if(cfg.autoAI && warmupActive) log('AutoAI: 熱機中，暫不送 AI');
      if(cfg.autoAI && !readyEnough) log(`AutoAI: ready symbols(${preselect.length}) < MIN_READY(${cfg.minReady})，暫不送 AI`);
    }
  }

  $('scannerStatus').textContent = `READY（cycle ${currentCycleId}）`;
}

function renderTop10(rows){
  const tb = $('top10Body');
  tb.innerHTML='';
  rows.forEach((r,i)=>{
    const tr=document.createElement('tr');
    tr.innerHTML = `
      <td class="mono">${i+1}</td>
      <td class="mono">${r.symbol}</td>
      <td>${fmt(r.score,0)}</td>
      <td>${fmt(r.anomScore,0)}</td>
      <td>${r.bias}(${r.biasStrength})</td>
      <td>${fmt(r.spreadZ,2)}</td>
      <td>${fmt(r.disZ,2)}</td>
      <td>${fmt(r.liqZ,2)}</td>
      <td>${fmt(r.vacuumZ,2)}</td>
      <td>${fmt(r.cvdZ,2)}</td>
      <td>${fmt(r.spreadPct,3)}</td>
      <td>${fmt(r.markDisPct,3)}</td>
    `;
    tb.appendChild(tr);
  });
}

// ---------------------------
// AI send + Journal
// ---------------------------
function addJournal(entry){
  const j = loadJournal();
  j.unshift(entry);
  if(j.length>200) j.pop();
  saveJournal(j);
  renderJournal();
}

function renderJournal(){
  const j = loadJournal();
  $('journalCount').textContent = String(j.length);
  if(!j.length){ $('journalBox').textContent = '（尚無日誌）'; return; }
  // show latest 8 compact
  const view = j.slice(0,8).map(x=>{
    const t = tsToLocal(x.ts);
    return [
      `# ${t} | cycle=${x.cycleId} | model=${x.model} | prompt_hash=${x.promptHash} | latencyMs=${x.latencyMs}`,
      `topK=${(x.topK||[]).join(',')}`,
      `ai_raw_excerpt=${(x.aiText||'').slice(0,240).replace(/\n/g,' ')}`,
      `parse_ok=${x.parseOk} ${x.parseOk?'' : ('err='+x.parseErr)}`,
      '—'.repeat(52)
    ].join('\n');
  }).join('\n');
  $('journalBox').textContent = view;
}

async function sendToAI(snapshot){
  const cfg = getCfg();
  const key = ($('groqKey').value || '').trim();
  if(!key){
    log('Groq key 未輸入，跳過 AI');
    return;
  }

  // prompt
  const rawPrompt = ($('promptOverride').value || '').trim() || DEFAULT_PROMPT;
  const prompt = applyPromptTemplate(rawPrompt, cfg);
  const promptHash = await sha1(prompt);

  const model = $('groqModel').value;
  const systemPrompt = 'You are a trading decision engine. Output STRICT JSON only. No markdown. No extra text.';
  const userContent = `Snapshot:\n${JSON.stringify(snapshot)}`;

  $('aiStatus').textContent = 'AI：呼叫中…';
  try{
    const resp = await callGroq(model, key, systemPrompt, userContent);
    $('aiOut').textContent = resp.content || '(empty)';

    const parsed = safeJsonParse(resp.content || '');
    const parseOk = parsed.ok && parsed.value && typeof parsed.value==='object' && Array.isArray(parsed.value.trades);

    addJournal({
      ts: now(),
      cycleId: currentCycleId,
      model,
      promptHash,
      prompt,
      topK: snapshot.symbols.map(s=>s.symbol),
      snapshot,
      aiText: resp.content,
      latencyMs: resp.latencyMs,
      parseOk,
      parseErr: parseOk ? null : (parsed.ok ? 'schema mismatch (missing trades[])' : parsed.error),
    });

    $('aiStatus').textContent = parseOk ? `AI：完成（解析 OK，${resp.latencyMs}ms）` : `AI：完成（解析失敗）`;
    log(`AI done. parseOk=${parseOk} latency=${resp.latencyMs}ms`);

  } catch(e){
    $('aiStatus').textContent = `AI：錯誤：${e?.message||String(e)}`;
    $('aiOut').textContent = `ERROR: ${e?.message||String(e)}`;
    log(`AI error: ${e?.message||String(e)}`);
  }
}

// ---------------------------
// Export
// ---------------------------
function download(filename, text){
  const blob = new Blob([text], { type:'application/octet-stream' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url; a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

function exportJson(){
  const j = loadJournal();
  download(`trident_journal_${new Date().toISOString().slice(0,10)}.json`, JSON.stringify(j, null, 2));
}

function csvEscape(s){
  const t = String(s ?? '');
  if(/[\n\r,\"]/g.test(t)) return '"'+t.replaceAll('"','""')+'"';
  return t;
}

function exportCsv(){
  const j = loadJournal();
  const header = ['ts','cycleId','model','promptHash','latencyMs','parseOk','topK','aiText'];
  const rows = [header.join(',')];
  for(const x of j){
    rows.push([
      x.ts,
      x.cycleId,
      x.model,
      x.promptHash,
      x.latencyMs,
      x.parseOk,
      (x.topK||[]).join('|'),
      (x.aiText||'').slice(0,2000)
    ].map(csvEscape).join(','));
  }
  download(`trident_journal_${new Date().toISOString().slice(0,10)}.csv`, rows.join('\n'));
}

// ---------------------------
// Lifecycle
// ---------------------------
function bindUI(){
  // load cfg -> fill UI
  const cfg = getCfg();
  $('universeSize').value = cfg.universeSize;
  $('preselectSize').value = cfg.preselectSize;
  $('topK').value = cfg.topK;
  $('intervalSec').value = cfg.intervalSec;
  $('warmupMin').value = cfg.warmupMin;
  $('minReady').value = cfg.minReady;
  $('concurrency').value = cfg.concurrency;

  $('minConfidence').value = cfg.minConfidence;
  $('tierTrend').value = cfg.tierTrend;
  $('tierRunner').value = cfg.tierRunner;
  $('tradeCooldown').value = cfg.tradeCooldown;
  $('noFlipMin').value = cfg.noFlipMin;

  $('groqModel').value = cfg.groqModel;
  $('autoAI').checked = cfg.autoAI;
  $('promptOverride').value = cfg.promptOverride || DEFAULT_PROMPT;

  // key stored separately (optional)
  const k = localStorage.getItem('groq_key') || '';
  if(k) $('groqKey').value = k;

  // listeners
  const saveFromUI = ()=>{
    const next = {
      universeSize: Number($('universeSize').value||300),
      preselectSize: Number($('preselectSize').value||60),
      topK: Number($('topK').value||10),
      intervalSec: Number($('intervalSec').value||60),
      warmupMin: Number($('warmupMin').value||10),
      minReady: Number($('minReady').value||60),
      concurrency: Number($('concurrency').value||10),
      minConfidence: Number($('minConfidence').value||65),
      tierTrend: Number($('tierTrend').value||75),
      tierRunner: Number($('tierRunner').value||85),
      tradeCooldown: Number($('tradeCooldown').value||30),
      noFlipMin: Number($('noFlipMin').value||60),
      groqModel: $('groqModel').value,
      autoAI: $('autoAI').checked,
      promptOverride: $('promptOverride').value,
    };
    saveCfg(next);
  };

  ['universeSize','preselectSize','topK','intervalSec','warmupMin','minReady','concurrency','minConfidence','tierTrend','tierRunner','tradeCooldown','noFlipMin','groqModel','autoAI','promptOverride']
    .forEach(id=> $(id).addEventListener('change', saveFromUI));

  $('groqKey').addEventListener('change', ()=>{
    localStorage.setItem('groq_key', ($('groqKey').value||'').trim());
  });

  $('startBtn').addEventListener('click', start);
  $('stopBtn').addEventListener('click', stop);
  $('aiBtn').addEventListener('click', async ()=>{
    if(!lastSnapshot){ log('尚無 Snapshot，先跑一次 cycle'); return; }
    await sendToAI(lastSnapshot);
  });
  $('resetPromptBtn').addEventListener('click', ()=>{
    $('promptOverride').value = DEFAULT_PROMPT;
    saveFromUI();
  });

  $('exportJsonBtn').addEventListener('click', exportJson);
  $('exportCsvBtn').addEventListener('click', exportCsv);
  $('clearJournalBtn').addEventListener('click', ()=>{
    localStorage.removeItem(LS_JOURNAL);
    renderJournal();
    log('Journal cleared');
  });

  $('copySnapshotBtn').addEventListener('click', async ()=>{
    if(!lastSnapshot){ log('尚無 Snapshot'); return; }
    await navigator.clipboard.writeText(JSON.stringify(lastSnapshot));
    log('Snapshot copied to clipboard');
  });
}

async function start(){
  if(running) return;
  running=true;
  setRunningUI(true);
  startedAt = now();
  $('lastCycleAt').textContent='-';
  $('scannerStatus').textContent='初始化…';

  try{
    await loadExchangeInfo();
    await load24hTickers();
    pickTopByVolxRange(getCfg().universeSize);
  } catch(e){
    log(`Init error: ${e?.message||String(e)}`);
    $('scannerStatus').textContent='初始化失敗';
    running=false;
    setRunningUI(false);
    return;
  }

  log('Scanner started');
  tickCountdown();
  scheduleNext(0);
}

function stop(){
  running=false;
  setRunningUI(false);
  if(loopTimer) clearTimeout(loopTimer);
  loopTimer=null;
  if(countdownTimer) clearInterval(countdownTimer);
  countdownTimer=null;
  $('nextCycleIn').textContent='-';
  $('scannerStatus').textContent='已停止';
  log('Scanner stopped');
}

function scheduleNext(delayMs){
  if(!running) return;
  const cfg = getCfg();
  nextCycleAt = now() + delayMs;
  if(loopTimer) clearTimeout(loopTimer);
  loopTimer = setTimeout(async ()=>{
    if(!running) return;
    try{
      await runCycle();
    } catch(e){
      log(`Cycle error: ${e?.message||String(e)}`);
      $('scannerStatus').textContent='Cycle error（看系統 log）';
    }
    scheduleNext(cfg.intervalSec*1000);
  }, delayMs);
}

function tickCountdown(){
  if(countdownTimer) clearInterval(countdownTimer);
  countdownTimer = setInterval(()=>{
    if(!running){ $('nextCycleIn').textContent='-'; return; }
    const left = Math.max(0, Math.ceil((nextCycleAt - now())/1000));
    $('nextCycleIn').textContent = `${left}s`;
  }, 250);
}

// ---------------------------
// Boot
// ---------------------------
(function init(){
  initTabs();
  bindUI();
  renderJournal();
  setRunningUI(false);
  $('scannerStatus').textContent='-';
  $('warmupState').textContent='-';
  $('snapshotBox').textContent='（尚無 Snapshot）';
  log('Ready.');
})();
