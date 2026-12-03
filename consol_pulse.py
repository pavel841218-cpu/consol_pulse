import asyncio
import aiohttp
from aiohttp import web, WSMsgType
import os
import time
import json
import logging
from collections import defaultdict, deque
from html import escape

# ============================================================
# ПАМП-ХАНТЕР v40.3 — SMC DUAL CVD (АБСОЛЮТНЫЙ ФИНАЛ)
# ============================================================

BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
CHAT_ID = os.environ.get("CHAT_ID", "")
PORT = int(os.environ.get("PORT", "10000"))

# --- ЮНИВЕРС И ЛИКВИДНОСТЬ ---
MIN_VOLUME_24H = float(os.environ.get("MIN_VOLUME_24H", "5000000"))
MAX_COINS_TO_TRACK = int(os.environ.get("MAX_COINS_TO_TRACK", "80"))
MIN_PRICE = float(os.environ.get("MIN_PRICE", "0.001"))
MAX_PRICE = float(os.environ.get("MAX_PRICE", "1.0"))

# --- НАСТРОЙКИ ПОЛКИ (Интерес) ---
SHELF_HOURS = 6
SHELF_MAX_RANGE_PCT = 5.0
MIN_OI_GROWTH_PCT = 15.0
MIN_OI_DELTA_15M = 2.5
MAX_FUNDING_RATE = -0.0001

# --- НАСТРОЙКИ ВХОДА (SMC) ---
BREAKOUT_TOLERANCE = float(os.environ.get("BREAKOUT_TOLERANCE", "0.995"))
SPOT_CVD_WINDOW_SEC = int(os.environ.get("SPOT_CVD_WINDOW_SEC", "300"))
SPOT_CVD_THRESHOLD_USD = float(os.environ.get("SPOT_CVD_THRESHOLD_USD", "10000"))
FUTURES_CVD_THRESHOLD_USD = float(os.environ.get("FUTURES_CVD_THRESHOLD_USD", "15000"))
MIN_WHALE_TRADE_USD = float(os.environ.get("MIN_WHALE_TRADE_USD", "1000"))
MAX_LATE_PCT = float(os.environ.get("MAX_LATE_PCT", "3.0"))
SMC_RETRACE_TIMEOUT = int(os.environ.get("SMC_RETRACE_TIMEOUT", "300"))
SMC_RETRACE_PCT = float(os.environ.get("SMC_RETRACE_PCT", "0.50"))
SMC_STOP_OFFSET_PCT = float(os.environ.get("SMC_STOP_OFFSET_PCT", "0.012"))

# --- НАСТРОЙКИ ВЫХОДА ---
TRAILING_STOP_PCT = float(os.environ.get("TRAILING_STOP_PCT", "0.05"))
OI_DUMP_THRESHOLD = float(os.environ.get("OI_DUMP_THRESHOLD", "0.80"))
OI_EXIT_PRICE_DROP_PCT = float(os.environ.get("OI_EXIT_PRICE_DROP_PCT", "0.02"))

COOLDOWN_SEC = int(os.environ.get("COOLDOWN_SEC", "14400"))
SMC_RETRY_COOLDOWN_SEC = int(os.environ.get("SMC_RETRY_COOLDOWN_SEC", "900"))
WATCHLIST_TTL = int(os.environ.get("WATCHLIST_TTL", "86400"))
PERSIST_PATH = "/tmp/pump_hunter_v40_state.json"
PERSIST_INTERVAL = 300

BYBIT_BASE = "https://api.bybit.com"
BITGET_BASE = "https://api.bitget.com"
BYBIT_WS_FUT = "wss://stream.bybit.com/v5/public/linear"
BYBIT_WS_SPOT = "wss://stream.bybit.com/v5/public/spot"

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("PUMP-HUNTER-v40.3")

SESSION = None
WATCHLIST = {}
ACTIVE_PUMPS = {}
LAST_SIGNAL = {}
SMC_BLOCKED_UNTIL = {}
WS_FUT_SUBSCRIBED = set()
WS_SPOT_SUBSCRIBED = set()
WS_FUT_TRADES_SUBSCRIBED = set()
HTTP_SEMAPHORE = asyncio.Semaphore(10)
STATE_LOCK = asyncio.Lock()

OI_HISTORY = defaultdict(lambda: deque(maxlen=24))
SPOT_CVD_HISTORY = defaultdict(lambda: deque(maxlen=15000))
FUTURES_CVD_HISTORY = defaultdict(lambda: deque(maxlen=15000))

SMC_PENDING = {}

STATS = {
    "scans": 0, "shelves": 0, "entries": 0, "exits": 0,
    "invalidated": 0, "late_rejected": 0, "smc_wait": 0,
    "smc_entered": 0, "smc_weak_cvd": 0, "dual_cvd_entries": 0
}

def num(v, default=0.0):
    try: return float(v) if v is not None else default
    except (TypeError, ValueError): return default

def norm(s):
    if not s: return ""
    s = str(s).upper()
    for suf in ("USDT", "-USDT", "_USDT", "PERP"):
        if s.endswith(suf): return s[:-len(suf)]
    return s

async def send_tg(text):
    if not BOT_TOKEN or not CHAT_ID or SESSION is None: return False
    try:
        async with SESSION.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                                json={"chat_id": CHAT_ID, "text": text, "parse_mode": "HTML"},
                                timeout=aiohttp.ClientTimeout(total=8)) as r:
            return r.status == 200
    except Exception: return False

# ============================================================
# ПЕРСИСТЕНТНОСТЬ
# ============================================================

def save_state():
    try:
        data = {
            "oi_history": {b: list(dq) for b, dq in OI_HISTORY.items()},
            "watchlist": WATCHLIST, "active_pumps": ACTIVE_PUMPS,
            "smc_pending": SMC_PENDING, "last_signal": LAST_SIGNAL,
            "smc_blocked_until": SMC_BLOCKED_UNTIL,
            "saved_at": time.time(),
        }
        tmp = PERSIST_PATH + ".tmp"
        with open(tmp, "w") as f: json.dump(data, f)
        os.replace(tmp, PERSIST_PATH)
    except Exception: pass

def load_state():
    if not os.path.exists(PERSIST_PATH): return
    try:
        with open(PERSIST_PATH, "r") as f: data = json.load(f)
        now = time.time()
        for b, points in data.get("oi_history", {}).items():
            for ts, val in points:
                if now - ts < 6 * 3600: OI_HISTORY[b].append((ts, val))
        WATCHLIST.update(data.get("watchlist", {}))
        ACTIVE_PUMPS.update(data.get("active_pumps", {}))
        SMC_PENDING.update(data.get("smc_pending", {}))
        LAST_SIGNAL.update(data.get("last_signal", {}))
        SMC_BLOCKED_UNTIL.update({k: v for k, v in data.get("smc_blocked_until", {}).items() if v > now})
        log.info(f"💾 Состояние загружено: Watch={len(WATCHLIST)}, SMC={len(SMC_PENDING)}")
    except Exception: pass

async def persist_loop():
    while True:
        await asyncio.sleep(PERSIST_INTERVAL)
        save_state()

# ============================================================
# 1. РАЗВЕДКА (Память + Дельта)
# ============================================================

async def fetch_bitget_symbols():
    url = f"{BITGET_BASE}/api/v2/mix/market/tickers"
    params = {"productType": "USDT-FUTURES"}
    async with HTTP_SEMAPHORE:
        try:
            async with SESSION.get(url, params=params, timeout=aiohttp.ClientTimeout(total=8)) as r:
                if r.status != 200: return set()
                data = await r.json()
                if data.get("code") != "00000": return set()
                return {norm(x["symbol"]) for x in data.get("data", []) if str(x.get("symbol", "")).endswith("USDT")}
        except Exception: return set()

async def check_deep_shelf(base):
    symbol = f"{base}USDT"
    url_kline = f"{BYBIT_BASE}/v5/market/kline"
    params_kline = {"category": "linear", "symbol": symbol, "interval": "60", "limit": "8"}
    url_oi = f"{BYBIT_BASE}/v5/market/open-interest"
    params_oi = {"category": "linear", "symbol": symbol, "intervalTime": "1h", "limit": "7"}
    url_fund = f"{BYBIT_BASE}/v5/market/tickers"
    params_fund = {"category": "linear", "symbol": symbol}

    try:
        async with HTTP_SEMAPHORE:
            async with SESSION.get(url_kline, params=params_kline, timeout=aiohttp.ClientTimeout(total=5)) as r:
                if r.status != 200: return "fail_data", None
                data_k = await r.json()
                rows_k = list(data_k.get("result", {}).get("list", []))
                rows_k.reverse()
                closed = rows_k[:-1]
                if len(closed) < SHELF_HOURS: return "fail_data", None
                shelf = closed[-SHELF_HOURS:]
                max_high = max(num(c[2]) for c in shelf)
                min_low = min(num(c[3]) for c in shelf)
                if min_low <= 0: return "fail_data", None
                range_pct = ((max_high - min_low) / min_low) * 100
                if range_pct > SHELF_MAX_RANGE_PCT: return "fail_range", None
                avg_vol_1h_usd = sum(num(c[5]) * num(c[4]) for c in shelf) / len(shelf)
                avg_vol_1m_usd = avg_vol_1h_usd / 60.0

        async with HTTP_SEMAPHORE:
            async with SESSION.get(url_oi, params=params_oi, timeout=aiohttp.ClientTimeout(total=5)) as r:
                if r.status != 200: return "fail_data", None
                data_o = await r.json()
                rows_o = list(data_o.get("result", {}).get("list", []))
                rows_o.reverse()
                if not rows_o: return "fail_data", None
                current_oi = num(rows_o[-1].get("openInterest"))
                if current_oi <= 0: return "fail_data", None
                now_ts = time.time()
                prev_oi_val = num(rows_o[-2].get("openInterest")) if len(rows_o) >= 2 else current_oi
                if not OI_HISTORY[base] and prev_oi_val > 0:
                    OI_HISTORY[base].append((now_ts - 900, prev_oi_val))
                last_oi = OI_HISTORY[base][-1][1] if OI_HISTORY[base] else current_oi
                delta_15m = ((current_oi - last_oi) / last_oi) * 100 if last_oi > 0 else 0.0
                OI_HISTORY[base].append((now_ts, current_oi))
                if len(OI_HISTORY[base]) >= 2:
                    start_oi = OI_HISTORY[base][0][1]
                    total_growth = ((current_oi - start_oi) / start_oi) * 100 if start_oi > 0 else 0.0
                else:
                    total_growth = 0.0

        async with HTTP_SEMAPHORE:
            async with SESSION.get(url_fund, params=params_fund, timeout=aiohttp.ClientTimeout(total=5)) as r:
                if r.status != 200: return "fail_data", None
                data_f = await r.json()
                rows_f = data_f.get("result", {}).get("list", [])
                if not rows_f: return "fail_data", None
                funding = num(rows_f[0].get("fundingRate"))

        is_growing = (total_growth >= MIN_OI_GROWTH_PCT) or (delta_15m >= MIN_OI_DELTA_15M)
        if not is_growing: return "fail_oi", None
        if funding > MAX_FUNDING_RATE: return "fail_funding", None

        return "ok", {
            "high": max_high, "low": min_low, "range": range_pct,
            "oi_growth": total_growth, "delta_15m": delta_15m,
            "funding": funding, "avg_vol_1m_usd": avg_vol_1m_usd,
            "current_oi": current_oi, "created_at": time.time(),
        }
    except Exception:
        return "err", None

async def scanner_loop():
    while True:
        log.info("🕵️‍♂️ SMC Dual CVD Скан (v40.3)...")
        try:
            async with HTTP_SEMAPHORE:
                async with SESSION.get(f"{BYBIT_BASE}/v5/market/tickers?category=linear", timeout=aiohttp.ClientTimeout(total=8)) as r:
                    d = await r.json()
                    tickers = [
                        (norm(x["symbol"]), num(x.get("turnover24h")))
                        for x in d.get("result", {}).get("list", [])
                        if str(x.get("symbol", "")).endswith("USDT")
                        and num(x.get("turnover24h")) > MIN_VOLUME_24H
                        and MIN_PRICE <= num(x.get("lastPrice")) <= MAX_PRICE
                    ]
                    tickers.sort(key=lambda x: x[1], reverse=True)

            bitget_bases = await fetch_bitget_symbols()
            if not bitget_bases:
                await asyncio.sleep(60)
                continue

            valid = [t[0] for t in tickers if t[0] in bitget_bases][:MAX_COINS_TO_TRACK]
            STATS["scans"] += 1
            sem = asyncio.Semaphore(5)
            diag = {"ok": 0, "fail_range": 0, "fail_oi": 0, "fail_funding": 0, "fail_data": 0, "err": 0, "skipped": 0}

            async def worker(b):
                async with sem:
                    now_ts = time.time()
                    async with STATE_LOCK:
                        if b in ACTIVE_PUMPS or b in SMC_PENDING or now_ts - LAST_SIGNAL.get(b, 0) < COOLDOWN_SEC or now_ts < SMC_BLOCKED_UNTIL.get(b, 0):
                            diag["skipped"] += 1
                            return
                    status, res = await check_deep_shelf(b)
                    if status != "ok" or not res:
                        diag[status] = diag.get(status, 0) + 1
                        return

                    async with STATE_LOCK:
                        now_check = time.time()
                        if b in ACTIVE_PUMPS or b in SMC_PENDING or now_check - LAST_SIGNAL.get(b, 0) < COOLDOWN_SEC or now_check < SMC_BLOCKED_UNTIL.get(b, 0):
                            diag["skipped"] += 1
                            return
                        is_new = b not in WATCHLIST
                        WATCHLIST[b] = res
                        if is_new: STATS["shelves"] += 1
                    diag["ok"] += 1

                    if is_new:
                        delta_flag = "🚀 (Дельта!)" if res["delta_15m"] >= MIN_OI_DELTA_15M else ""
                        msg = (
                            f"🎯 <b>В ЗАСАДЕ (SMC Dual): {escape(b)}USDT</b>\n\n"
                            f"📦 <b>Полка (6ч):</b> {res['range']:.1f}%\n"
                            f"📈 <b>Рост OI (6ч):</b> +{res['oi_growth']:.1f}%\n"
                            f"⚡ <b>Дельта 15м:</b> +{res['delta_15m']:.1f}% {delta_flag}\n"
                            f"💸 <b>Funding:</b> {res['funding']*100:.3f}%\n\n"
                            f"🎯 <b>Пробой (BOS):</b> <code>{res['high'] * BREAKOUT_TOLERANCE:.6g}</code>\n"
                            f"⛔ <b>Инвалидация:</b> <code>{res['low']:.6g}</code>\n\n"
                            f"⏳ <i>Ждем BOS + откат. CVD: Spot + Futures.</i>"
                        )
                        asyncio.create_task(send_tg(msg))

            await asyncio.gather(*[worker(b) for b in valid])

            async with STATE_LOCK:
                now = time.time()
                for b in list(WATCHLIST.keys()):
                    if now - WATCHLIST[b]["created_at"] > WATCHLIST_TTL:
                        del WATCHLIST[b]
                        SPOT_CVD_HISTORY.pop(b, None)
                        FUTURES_CVD_HISTORY.pop(b, None)
                for b, until in list(SMC_BLOCKED_UNTIL.items()):
                    if until <= now:
                        del SMC_BLOCKED_UNTIL[b]
                watch_count = len(WATCHLIST)

            log.info(f"📊 Скан #{STATS['scans']}: Watch={watch_count} | SMC={len(SMC_PENDING)} | ok={diag['ok']}")

        except Exception as e:
            log.error(f"Scanner Error: {e}")
        await asyncio.sleep(900)

# ============================================================
# 2. ТРЕКЕР OI (Выход)
# ============================================================

async def oi_tracker_loop():
    while True:
        if ACTIVE_PUMPS:
            sem = asyncio.Semaphore(3)
            async def check_oi(base):
                async with sem:
                    async with STATE_LOCK:
                        pos = ACTIVE_PUMPS.get(base)
                        if not pos: return
                        max_oi_snapshot = pos["max_oi"]

                    url_oi = f"{BYBIT_BASE}/v5/market/open-interest"
                    params_oi = {"category": "linear", "symbol": f"{base}USDT", "intervalTime": "5min", "limit": "2"}
                    try:
                        async with HTTP_SEMAPHORE:
                            async with SESSION.get(url_oi, params=params_oi, timeout=aiohttp.ClientTimeout(total=5)) as r:
                                if r.status != 200: return
                                data = await r.json()
                                rows = data.get("result", {}).get("list", [])
                                if not rows: return
                                current_oi = num(rows[0].get("openInterest"))
                                if current_oi <= 0: return

                        async with STATE_LOCK:
                            pos = ACTIVE_PUMPS.get(base)
                            if not pos: return
                            if current_oi > pos["max_oi"]:
                                pos["max_oi"] = current_oi
                                max_oi_snapshot = current_oi
                            oi_drop_pct = (1.0 - current_oi / max_oi_snapshot) * 100 if max_oi_snapshot > 0 else 0.0
                            price_off_peak = pos["last_price"] < pos["max"] * (1.0 - OI_EXIT_PRICE_DROP_PCT)
                            if current_oi < pos["max_oi"] * OI_DUMP_THRESHOLD and price_off_peak:
                                del ACTIVE_PUMPS[base]
                                LAST_SIGNAL[base] = time.time()
                                STATS["exits"] += 1
                                pnl_pct = ((pos["last_price"] / pos["entry"]) - 1.0) * 100
                                msg = (
                                    f"🚨 <b>ВЫХОД ПО OI (СЛИВ): {escape(base)}USDT</b>\n\n"
                                    f"📉 <b>OI упал от пика:</b> -{oi_drop_pct:.1f}%\n"
                                    f"💰 <b>Цена:</b> {pos['last_price']:.6g} (пик {pos['max']:.6g})\n"
                                    f"💸 <b>Результат:</b> {pnl_pct:+.1f}%"
                                )
                                asyncio.create_task(send_tg(msg))
                    except Exception: pass
            async with STATE_LOCK:
                active_bases = list(ACTIVE_PUMPS.keys())
            await asyncio.gather(*[check_oi(b) for b in active_bases])
        await asyncio.sleep(300)

# ============================================================
# 3. ТИКОВЫЙ СНАЙПЕР (SMC: BOS -> Retrace -> Entry с Dual CVD)
# ============================================================

def get_spot_cvd(base, now_ts=None):
    if now_ts is None: now_ts = time.time()
    buf = SPOT_CVD_HISTORY.get(base)
    if not buf: return 0.0
    cutoff = now_ts - SPOT_CVD_WINDOW_SEC
    while buf and buf[0][0] < cutoff:
        buf.popleft()
    cvd = 0.0
    for ts, side, usd_val in buf:
        if ts >= cutoff:
            if side == "Buy": cvd += usd_val
            elif side == "Sell": cvd -= usd_val
    return cvd

def get_futures_cvd(base, now_ts=None):
    if now_ts is None: now_ts = time.time()
    buf = FUTURES_CVD_HISTORY.get(base)
    if not buf: return 0.0
    cutoff = now_ts - SPOT_CVD_WINDOW_SEC
    while buf and buf[0][0] < cutoff:
        buf.popleft()
    cvd = 0.0
    for ts, side, usd_val in buf:
        if ts >= cutoff:
            if side == "Buy": cvd += usd_val
            elif side == "Sell": cvd -= usd_val
    return cvd

async def process_tick(base, last_price):
    now = time.time()
    async with STATE_LOCK:
        # 1. SMC ОЖИДАНИЕ
        if base in SMC_PENDING:
            pending = SMC_PENDING[base]
            if now - pending["breakout_ts"] > SMC_RETRACE_TIMEOUT:
                del SMC_PENDING[base]
                SMC_BLOCKED_UNTIL[base] = now + SMC_RETRY_COOLDOWN_SEC
                log.info(f"⏰ SMC Таймаут: {base}")
                return
            if last_price < pending["wick_low"]:
                pending["wick_low"] = last_price
            if last_price <= pending["retrace_target"]:
                shelf = pending["shelf"]
                spot_cvd = get_spot_cvd(base, now_ts=now)
                fut_cvd = get_futures_cvd(base, now_ts=now)

                # DUAL CVD: входим, если хотя бы один > порога
                spot_ok = spot_cvd >= SPOT_CVD_THRESHOLD_USD
                fut_ok = fut_cvd >= FUTURES_CVD_THRESHOLD_USD

                if spot_ok or fut_ok:
                    stop_loss = pending["wick_low"] * (1.0 - SMC_STOP_OFFSET_PCT)
                    del SMC_PENDING[base]
                    SPOT_CVD_HISTORY.pop(base, None)
                    FUTURES_CVD_HISTORY.pop(base, None)
                    STATS["entries"] += 1
                    STATS["smc_entered"] += 1
                    if spot_ok and fut_ok: STATS["dual_cvd_entries"] += 1
                    ACTIVE_PUMPS[base] = {
                        "entry": last_price, "max": last_price,
                        "stop": stop_loss, "max_oi": shelf["current_oi"], "last_price": last_price,
                    }
                    source = []
                    if spot_ok: source.append(f"Spot +${spot_cvd:,.0f}")
                    if fut_ok: source.append(f"Fut +${fut_cvd:,.0f}")
                    msg = (
                        f"🚀 <b>ВХОД (SMC Dual): {escape(base)}USDT</b>\n\n"
                        f"📉 <b>Откат (Снятие стопов):</b> {last_price:.6g}\n"
                        f"📦 <b>Полка high:</b> {shelf['high']:.6g}\n"
                        f"🟢 <b>CVD:</b> {' | '.join(source)}\n"
                        f"🛑 <b>Стоп (за фитилем):</b> {stop_loss:.6g}\n"
                        f"🎯 <i>Вход на середине блока после BOS.</i>"
                    )
                    log.info(f"🚀 SMC ВХОД: {base} | CVD: {source}")
                    asyncio.create_task(send_tg(msg))
                    return
                else:
                    del SMC_PENDING[base]
                    SMC_BLOCKED_UNTIL[base] = now + SMC_RETRY_COOLDOWN_SEC
                    STATS["smc_weak_cvd"] += 1
                    log.info(f"⚠️ SMC CVD слабый (Spot ${spot_cvd:.0f}, Fut ${fut_cvd:.0f}): {base}")
                    return
            return

        # 2. WATCHLIST (Ждем BOS)
        if base in WATCHLIST:
            shelf = WATCHLIST[base]
            if last_price < shelf["low"]:
                del WATCHLIST[base]
                SPOT_CVD_HISTORY.pop(base, None)
                FUTURES_CVD_HISTORY.pop(base, None)
                STATS["invalidated"] += 1
                return
            if last_price > shelf["high"] * (1.0 + MAX_LATE_PCT / 100.0):
                STATS["late_rejected"] += 1
                return
            trigger_price = shelf["high"] * BREAKOUT_TOLERANCE
            if last_price >= trigger_price:
                spot_cvd = get_spot_cvd(base, now_ts=now)
                fut_cvd = get_futures_cvd(base, now_ts=now)
                spot_ok = spot_cvd >= SPOT_CVD_THRESHOLD_USD
                fut_ok = fut_cvd >= FUTURES_CVD_THRESHOLD_USD

                if spot_ok or fut_ok:
                    breakout_base = min(shelf["high"], last_price)
                    breakout_high = max(last_price, shelf["high"])
                    if breakout_high <= breakout_base:
                        breakout_high = breakout_base * 1.005
                    retrace_target = breakout_base + (breakout_high - breakout_base) * SMC_RETRACE_PCT
                    del WATCHLIST[base]
                    SMC_PENDING[base] = {
                        "shelf": shelf, "breakout_price": last_price,
                        "breakout_ts": now, "retrace_target": retrace_target,
                        "wick_low": last_price,
                    }
                    STATS["smc_wait"] += 1
                    source = []
                    if spot_ok: source.append(f"Spot +${spot_cvd:,.0f}")
                    if fut_ok: source.append(f"Fut +${fut_cvd:,.0f}")
                    msg = (
                        f"⚡ <b>BOS (Слом структуры): {escape(base)}USDT</b>\n\n"
                        f"📈 <b>Пробой:</b> {shelf['high']:.6g} → {last_price:.6g}\n"
                        f"🟢 <b>CVD:</b> {' | '.join(source)}\n"
                        f"🎯 <b>Цель отката (SMC):</b> {retrace_target:.6g}\n\n"
                        f"⏳ <i>Ждем снятия стопов (отката). Вход по лимитке.</i>"
                    )
                    log.info(f"⚡ BOS: {base} | CVD: {source}")
                    asyncio.create_task(send_tg(msg))
                    return
                else:
                    STATS["late_rejected"] += 1
                    return

        # 3. ВЕДЕНИЕ ПОЗИЦИИ
        if base in ACTIVE_PUMPS:
            pos = ACTIVE_PUMPS[base]
            pos["last_price"] = last_price
            if last_price > pos["max"]:
                pos["max"] = last_price
                pos["stop"] = max(pos["stop"], last_price * (1.0 - TRAILING_STOP_PCT))
            if last_price <= pos["stop"]:
                del ACTIVE_PUMPS[base]
                LAST_SIGNAL[base] = now
                STATS["exits"] += 1
                pnl_pct = ((last_price / pos["entry"]) - 1.0) * 100
                msg = f"🚨 <b>ВЫХОД ПО СТОПУ: {escape(base)}</b>\n📉 {last_price:.6g}\n💸 Результат: {pnl_pct:+.1f}%"
                asyncio.create_task(send_tg(msg))

# ============================================================
# WEBSOCKET LOOPS
# ============================================================

async def ws_fut_manager(ws):
    global WS_FUT_SUBSCRIBED, WS_FUT_TRADES_SUBSCRIBED
    while not ws.closed:
        try:
            async with STATE_LOCK:
                targets = set(WATCHLIST.keys()) | set(SMC_PENDING.keys()) | set(ACTIVE_PUMPS.keys())
            
            # 1. Тикеры для всех
            new = targets - WS_FUT_SUBSCRIBED
            unsub = WS_FUT_SUBSCRIBED - targets
            if new:
                args = [f"tickers.{b}USDT" for b in new]
                for i in range(0, len(args), 10):
                    await ws.send_json({"op": "subscribe", "args": args[i:i+10]})
                    await asyncio.sleep(0.1)
                WS_FUT_SUBSCRIBED.update(new)
            if unsub:
                args = [f"tickers.{b}USDT" for b in unsub]
                for i in range(0, len(args), 10):
                    await ws.send_json({"op": "unsubscribe", "args": args[i:i+10]})
                    await asyncio.sleep(0.1)
                WS_FUT_SUBSCRIBED.difference_update(unsub)

            # 2. Фьючерсные сделки для ВСЕХ в Watchlist (Dual CVD)
            new_tr = targets - WS_FUT_TRADES_SUBSCRIBED
            unsub_tr = WS_FUT_TRADES_SUBSCRIBED - targets
            if new_tr:
                args = [f"publicTrade.{b}USDT" for b in new_tr]
                for i in range(0, len(args), 10):
                    await ws.send_json({"op": "subscribe", "args": args[i:i+10]})
                    await asyncio.sleep(0.1)
                WS_FUT_TRADES_SUBSCRIBED.update(new_tr)
            if unsub_tr:
                args = [f"publicTrade.{b}USDT" for b in unsub_tr]
                for i in range(0, len(args), 10):
                    await ws.send_json({"op": "unsubscribe", "args": args[i:i+10]})
                    await asyncio.sleep(0.1)
                WS_FUT_TRADES_SUBSCRIBED.difference_update(unsub_tr)

            await asyncio.sleep(5)
        except Exception: await asyncio.sleep(5)

async def ws_spot_manager(ws):
    global WS_SPOT_SUBSCRIBED
    while not ws.closed:
        try:
            async with STATE_LOCK:
                targets = set(WATCHLIST.keys()) | set(SMC_PENDING.keys())
            
            new = targets - WS_SPOT_SUBSCRIBED
            unsub = WS_SPOT_SUBSCRIBED - targets
            if new:
                args = [f"publicTrade.{b}USDT" for b in new]
                for i in range(0, len(args), 10):
                    await ws.send_json({"op": "subscribe", "args": args[i:i+10]})
                    await asyncio.sleep(0.1)
                WS_SPOT_SUBSCRIBED.update(new)
            if unsub:
                args = [f"publicTrade.{b}USDT" for b in unsub]
                for i in range(0, len(args), 10):
                    await ws.send_json({"op": "unsubscribe", "args": args[i:i+10]})
                    await asyncio.sleep(0.1)
                WS_SPOT_SUBSCRIBED.difference_update(unsub)
            await asyncio.sleep(5)
        except Exception: await asyncio.sleep(5)

async def bybit_fut_ws_loop():
    global WS_FUT_SUBSCRIBED, WS_FUT_TRADES_SUBSCRIBED
    while True:
        try:
            async with SESSION.ws_connect(BYBIT_WS_FUT, heartbeat=20) as ws:
                WS_FUT_SUBSCRIBED = set()
                WS_FUT_TRADES_SUBSCRIBED = set()
                mgr = asyncio.create_task(ws_fut_manager(ws))
                try:
                    async for msg in ws:
                        if msg.type == WSMsgType.TEXT:
                            payload = json.loads(msg.data)
                            topic = payload.get("topic", "")
                            data = payload.get("data")
                            if not data: continue
                            
                            if topic.startswith("tickers."):
                                base = norm(topic.split(".")[-1])
                                items = data if isinstance(data, list) else [data]
                                for t in items:
                                    if not isinstance(t, dict): continue
                                    price = num(t.get("lastPrice"))
                                    if price > 0:
                                        await process_tick(base, price)
                            
                            elif topic.startswith("publicTrade."):
                                base = norm(topic.split(".")[-1])
                                trades = data if isinstance(data, list) else [data]
                                now_ts = time.time()
                                for tr in trades:
                                    if not isinstance(tr, dict): continue
                                    usd = num(tr.get("v")) * num(tr.get("p"))
                                    if usd >= MIN_WHALE_TRADE_USD:
                                        side = tr.get("S")
                                        if side in ("Buy", "Sell"):
                                            FUTURES_CVD_HISTORY[base].append((now_ts, side, usd))
                finally: mgr.cancel()
        except Exception as e:
            log.error(f"Fut WS Error: {e}")
            await asyncio.sleep(5)

async def bybit_spot_ws_loop():
    global WS_SPOT_SUBSCRIBED
    while True:
        try:
            async with SESSION.ws_connect(BYBIT_WS_SPOT, heartbeat=20) as ws:
                WS_SPOT_SUBSCRIBED = set()
                mgr = asyncio.create_task(ws_spot_manager(ws))
                try:
                    async for msg in ws:
                        if msg.type == WSMsgType.TEXT:
                            payload = json.loads(msg.data)
                            topic = payload.get("topic", "")
                            data = payload.get("data")
                            if not data or not topic.startswith("publicTrade."): continue
                            base = norm(topic.split(".")[-1])
                            trades = data if isinstance(data, list) else [data]
                            now_ts = time.time()
                            for tr in trades:
                                if not isinstance(tr, dict): continue
                                usd = num(tr.get("v")) * num(tr.get("p"))
                                if usd >= MIN_WHALE_TRADE_USD:
                                    side = tr.get("S")
                                    if side in ("Buy", "Sell"):
                                        SPOT_CVD_HISTORY[base].append((now_ts, side, usd))
                finally: mgr.cancel()
        except Exception as e:
            log.error(f"Spot WS Error: {e}")
            await asyncio.sleep(5)

# ============================================================
# WEB APP & LIFECYCLE
# ============================================================

async def index(req):
    now_ts = time.time()
    async with STATE_LOCK:
        watch_lines = [f"  - {b}: high={v['high']:.6g}, spot=${get_spot_cvd(b, now_ts):,.0f}, fut=${get_futures_cvd(b, now_ts):,.0f}" for b, v in WATCHLIST.items()]
        smc_lines = [f"  - {b}: target={v['retrace_target']:.6g}, wick={v['wick_low']:.6g}" for b, v in SMC_PENDING.items()]
        active_lines = [f"  - {b}: entry={v['entry']:.6g}, last={v['last_price']:.6g}, stop={v['stop']:.6g}" for b, v in ACTIVE_PUMPS.items()]
    header = f"v40.3 Dual | Scans: {STATS['scans']} | Watch: {len(watch_lines)} | SMC: {len(smc_lines)} | Active: {len(active_lines)} | Entries: {STATS['entries']} | Exits: {STATS['exits']} | Dual: {STATS['dual_cvd_entries']}"
    body = [header]
    if watch_lines:
        body.append("\nWATCHLIST:")
        body.extend(watch_lines)
    if smc_lines:
        body.append("\nSMC_PENDING:")
        body.extend(smc_lines)
    if active_lines:
        body.append("\nACTIVE_PUMPS:")
        body.extend(active_lines)
    return web.Response(text="\n".join(body), content_type="text/plain")

async def start(app):
    global SESSION
    SESSION = aiohttp.ClientSession()
    load_state()
    app["scan_task"] = asyncio.create_task(scanner_loop())
    app["ws_fut_task"] = asyncio.create_task(bybit_fut_ws_loop())
    app["ws_spot_task"] = asyncio.create_task(bybit_spot_ws_loop())
    app["oi_task"] = asyncio.create_task(oi_tracker_loop())
    app["persist_task"] = asyncio.create_task(persist_loop())
    await send_tg("👑 <b>v40.3 (SMC Dual CVD) запущен.</b>\nСлушаем и спот, и фьючерсы. Вход по первому подтверждению.")

async def stop(app):
    for t_name in ("scan_task", "ws_fut_task", "ws_spot_task", "oi_task", "persist_task"):
        t = app.get(t_name)
        if t: t.cancel()
    save_state()
    if SESSION: await SESSION.close()

app = web.Application()
app.router.add_get("/", index)
app.router.add_get("/health", index)
app.on_startup.append(start)
app.on_cleanup.append(stop)

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=PORT)
