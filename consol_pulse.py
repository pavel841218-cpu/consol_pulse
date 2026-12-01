import asyncio
from collections import defaultdict, deque
from html import escape
import json
import logging
import os
import time

import aiohttp
from aiohttp import web, WSMsgType

# ============================================================
# ПАМП-ХАНТЕР v38.0 — SHELF + SPOT CVD + SMART TICK EXIT (DIAG)
# ============================================================

BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
CHAT_ID = os.environ.get("CHAT_ID", "")
PORT = int(os.environ.get("PORT", "10000"))

MIN_VOLUME_24H = float(os.environ.get("MIN_VOLUME_24H", "2000000"))
MAX_COINS_TO_TRACK = int(os.environ.get("MAX_COINS_TO_TRACK", "80"))
MIN_PRICE = float(os.environ.get("MIN_PRICE", "0.001"))
MAX_PRICE = float(os.environ.get("MAX_PRICE", "1.0"))

# --- НАСТРОЙКИ ПОЛКИ (1H СТРУКТУРА) ---
SHELF_HOURS = 6
SHELF_MAX_RANGE_PCT = 5.0
MIN_OI_GROWTH_PCT = 20.0
MAX_FUNDING_RATE = -0.0001

# --- НАСТРОЙКИ ПРОБОЯ И СПОТОВОГО ДАВЛЕНИЯ (CVD) ---
BREAKOUT_TOLERANCE = float(os.environ.get("BREAKOUT_TOLERANCE", "1.0"))
SPOT_CVD_WINDOW_SEC = int(os.environ.get("SPOT_CVD_WINDOW_SEC", "300"))
SPOT_CVD_THRESHOLD_USD = float(os.environ.get("SPOT_CVD_THRESHOLD_USD", "20000"))
MIN_WHALE_TRADE_USD = float(os.environ.get("MIN_WHALE_TRADE_USD", "1000"))

# --- НАСТРОЙКИ ВЫХОДА ---
TRAILING_STOP_PCT = float(os.environ.get("TRAILING_STOP_PCT", "0.05"))
OI_DUMP_THRESHOLD = float(os.environ.get("OI_DUMP_THRESHOLD", "0.80"))
OI_EXIT_PRICE_DROP_PCT = float(os.environ.get("OI_EXIT_PRICE_DROP_PCT", "0.02"))

COOLDOWN_SEC = int(os.environ.get("COOLDOWN_SEC", "14400"))
WATCHLIST_TTL = int(os.environ.get("WATCHLIST_TTL", "86400"))

BYBIT_BASE = "https://api.bybit.com"
BITGET_BASE = "https://api.bitget.com"
BYBIT_WS_FUT = "wss://stream.bybit.com/v5/public/linear"
BYBIT_WS_SPOT = "wss://stream.bybit.com/v5/public/spot"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("PUMP-HUNTER-v38.0")

SESSION = None
WATCHLIST = {}
ACTIVE_PUMPS = {}
LAST_SIGNAL = {}
WS_FUT_SUBSCRIBED = set()
WS_SPOT_SUBSCRIBED = set()

HTTP_SEMAPHORE = asyncio.Semaphore(10)
STATE_LOCK = asyncio.Lock()
SPOT_CVD_HISTORY = defaultdict(lambda: deque(maxlen=15000))

STATS = {
    "scans": 0,
    "shelves": 0,
    "entries": 0,
    "exits": 0,
    "invalidated": 0,
    "spot_trades": 0,
}


def num(v, default=0.0):
    try:
        return float(v) if v is not None else default
    except (TypeError, ValueError):
        return default


def norm(s):
    if not s:
        return ""
    s = str(s).upper()
    for suf in ("USDT", "-USDT", "_USDT", "PERP"):
        if s.endswith(suf):
            return s[: -len(suf)]
    return s


async def send_tg(text):
    if not BOT_TOKEN or not CHAT_ID or SESSION is None:
        return False
    try:
        async with SESSION.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={"chat_id": CHAT_ID, "text": text, "parse_mode": "HTML"},
            timeout=aiohttp.ClientTimeout(total=8),
        ) as r:
            return r.status == 200
    except Exception:
        return False


# ============================================================
# 1. РАЗВЕДКА (Bybit + Bitget Universe)
# ============================================================

async def fetch_bitget_symbols():
    url = f"{BITGET_BASE}/api/v2/mix/market/tickers"
    params = {"productType": "USDT-FUTURES"}
    async with HTTP_SEMAPHORE:
        try:
            async with SESSION.get(url, params=params, timeout=aiohttp.ClientTimeout(total=8)) as r:
                if r.status != 200:
                    return set()
                data = await r.json()
                if data.get("code") != "00000":
                    return set()
                return {
                    norm(x["symbol"])
                    for x in data.get("data", [])
                    if str(x.get("symbol", "")).endswith("USDT")
                }
        except Exception:
            return set()


async def check_deep_shelf(base):
    """
    Возвращает кортеж (status, data_or_none), где status:
    - "ok"
    - "fail_range"
    - "fail_oi"
    - "fail_funding"
    - "fail_data"
    - "err"
    """
    symbol = f"{base}USDT"
    url_kline = f"{BYBIT_BASE}/v5/market/kline"
    params_kline = {"category": "linear", "symbol": symbol, "interval": "60", "limit": "8"}
    url_oi = f"{BYBIT_BASE}/v5/market/open-interest"
    params_oi = {"category": "linear", "symbol": symbol, "intervalTime": "1h", "limit": "8"}
    url_fund = f"{BYBIT_BASE}/v5/market/tickers"
    params_fund = {"category": "linear", "symbol": symbol}

    try:
        async with HTTP_SEMAPHORE:
            async with SESSION.get(url_kline, params=params_kline, timeout=aiohttp.ClientTimeout(total=5)) as r:
                if r.status != 200:
                    return "fail_data", None
                data_k = await r.json()
                rows_k = list(data_k.get("result", {}).get("list", []))
                rows_k.reverse()
                closed_candles = rows_k[:-1]
                if len(closed_candles) < SHELF_HOURS:
                    return "fail_data", None

                shelf = closed_candles[-SHELF_HOURS:]
                max_high = max(num(c[2]) for c in shelf)
                min_low = min(num(c[3]) for c in shelf)
                if min_low <= 0:
                    return "fail_data", None

                range_pct = ((max_high - min_low) / min_low) * 100
                if range_pct > SHELF_MAX_RANGE_PCT:
                    return "fail_range", None

        async with HTTP_SEMAPHORE:
            async with SESSION.get(url_oi, params=params_oi, timeout=aiohttp.ClientTimeout(total=5)) as r:
                if r.status != 200:
                    return "fail_data", None
                data_o = await r.json()
                rows_o = list(data_o.get("result", {}).get("list", []))
                rows_o.reverse()
                closed_oi = rows_o[:-1]
                if len(closed_oi) < SHELF_HOURS:
                    return "fail_data", None

                oi_slice = closed_oi[-SHELF_HOURS:]
                start_oi = num(oi_slice[0].get("openInterest"))
                end_oi = num(oi_slice[-1].get("openInterest"))
                if start_oi <= 0:
                    return "fail_data", None
                bybit_oi_growth = ((end_oi - start_oi) / start_oi) * 100

        async with HTTP_SEMAPHORE:
            async with SESSION.get(url_fund, params=params_fund, timeout=aiohttp.ClientTimeout(total=5)) as r:
                if r.status != 200:
                    return "fail_data", None
                data_f = await r.json()
                rows_f = data_f.get("result", {}).get("list", [])
                if not rows_f:
                    return "fail_data", None
                funding = num(rows_f[0].get("fundingRate"))

        if bybit_oi_growth < MIN_OI_GROWTH_PCT:
            return "fail_oi", None
        if funding > MAX_FUNDING_RATE:
            return "fail_funding", None

        return "ok", {
            "high": max_high,
            "low": min_low,
            "range": range_pct,
            "oi_growth": bybit_oi_growth,
            "funding": funding,
            "current_oi": end_oi,
            "created_at": time.time(),
        }
    except Exception as e:
        log.warning(f"⚠️ Ошибка проверки полки {base}: {e}")
        return "err", None


async def scanner_loop():
    while True:
        log.info("🕵️‍♂️ Скан полок (Bybit + Bitget)...")
        try:
            async with HTTP_SEMAPHORE:
                async with SESSION.get(
                    f"{BYBIT_BASE}/v5/market/tickers?category=linear",
                    timeout=aiohttp.ClientTimeout(total=8),
                ) as r:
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
                log.warning("⚠️ Bitget вернул пустой список, повтор через 60 сек.")
                await asyncio.sleep(60)
                continue

            valid = [t[0] for t in tickers if t[0] in bitget_bases][:MAX_COINS_TO_TRACK]
            STATS["scans"] += 1
            sem = asyncio.Semaphore(5)

            scan_diag = {
                "skipped": 0,
                "fail_range": 0,
                "fail_oi": 0,
                "fail_funding": 0,
                "fail_data": 0,
                "err": 0,
                "ok": 0,
            }

            async def worker(b):
                async with sem:
                    now_ts = time.time()
                    async with STATE_LOCK:
                        if b in ACTIVE_PUMPS or now_ts - LAST_SIGNAL.get(b, 0) < COOLDOWN_SEC:
                            scan_diag["skipped"] += 1
                            return
                    status, res = await check_deep_shelf(b)
                    if status != "ok" or not res:
                        scan_diag[status] = scan_diag.get(status, 0) + 1
                        return

                    async with STATE_LOCK:
                        if b in ACTIVE_PUMPS or time.time() - LAST_SIGNAL.get(b, 0) < COOLDOWN_SEC:
                            scan_diag["skipped"] += 1
                            return
                        is_new = b not in WATCHLIST
                        WATCHLIST[b] = res
                        if is_new:
                            STATS["shelves"] += 1
                    scan_diag["ok"] += 1

                    if is_new:
                        trigger_price = res["high"] * BREAKOUT_TOLERANCE
                        msg = (
                            f"🎯 <b>В ЗАСАДЕ (v38.0): {escape(b)}USDT</b>\n\n"
                            f"📦 <b>Полка (6ч):</b> {res['range']:.1f}%\n"
                            f"📈 <b>Рост OI:</b> +{res['oi_growth']:.1f}%\n"
                            f"💸 <b>Funding:</b> {res['funding']*100:.3f}%\n\n"
                            f"🚀 <b>Пробой:</b> <code>{trigger_price:.6g}</code>\n"
                            f"⛔ <b>Инвалидация:</b> <code>{res['low']:.6g}</code>\n"
                            f"⏳ <i>Ждём пробой + спотовый CVD >= ${SPOT_CVD_THRESHOLD_USD:,.0f}</i>"
                        )
                        asyncio.create_task(send_tg(msg))

            await asyncio.gather(*[worker(b) for b in valid])

            now = time.time()
            async with STATE_LOCK:
                for b in list(WATCHLIST.keys()):
                    if now - WATCHLIST[b]["created_at"] > WATCHLIST_TTL:
                        del WATCHLIST[b]
                        SPOT_CVD_HISTORY.pop(b, None)
                watch_count = len(WATCHLIST)

            log.info(
                f"📊 Итог скана #{STATS['scans']}: кандидатов={len(valid)} | "
                f"в засаду={scan_diag['ok']} (всего Watch={watch_count}) | "
                f"отсев: range={scan_diag['fail_range']}, oi={scan_diag['fail_oi']}, "
                f"funding={scan_diag['fail_funding']}, data={scan_diag['fail_data']}, err={scan_diag['err']}"
            )

        except Exception as e:
            log.error(f"Scanner Error: {e}")
        await asyncio.sleep(900)


# ============================================================
# 2. ТРЕКЕР OI (Выход при разгрузке позиций)
# ============================================================

async def oi_tracker_loop():
    while True:
        if ACTIVE_PUMPS:
            sem = asyncio.Semaphore(3)

            async def check_oi(base):
                async with sem:
                    async with STATE_LOCK:
                        pos = ACTIVE_PUMPS.get(base)
                        if not pos:
                            return
                        max_oi_snapshot = pos["max_oi"]

                    url_oi = f"{BYBIT_BASE}/v5/market/open-interest"
                    params_oi = {
                        "category": "linear",
                        "symbol": f"{base}USDT",
                        "intervalTime": "5min",
                        "limit": "2",
                    }
                    try:
                        async with HTTP_SEMAPHORE:
                            async with SESSION.get(
                                url_oi, params=params_oi, timeout=aiohttp.ClientTimeout(total=5)
                            ) as r:
                                if r.status != 200:
                                    return
                                data = await r.json()
                                rows = data.get("result", {}).get("list", [])
                                if not rows:
                                    return
                                current_oi = num(rows[0].get("openInterest"))
                                if current_oi <= 0:
                                    return

                        async with STATE_LOCK:
                            pos = ACTIVE_PUMPS.get(base)
                            if not pos:
                                return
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
                    except Exception:
                        pass

            async with STATE_LOCK:
                active_bases = list(ACTIVE_PUMPS.keys())
            await asyncio.gather(*[check_oi(b) for b in active_bases])
        await asyncio.sleep(300)


# ============================================================
# 3. СПОТОВЫЙ CVD И ТИКОВЫЙ СНАЙПЕР (WS Bybit)
# ============================================================

def get_spot_cvd(base, now_ts=None):
    if now_ts is None:
        now_ts = time.time()
    buf = SPOT_CVD_HISTORY.get(base)
    if not buf:
        return 0.0

    cutoff = now_ts - SPOT_CVD_WINDOW_SEC
    while buf and buf[0][0] < cutoff:
        buf.popleft()

    cvd = 0.0
    for ts, side, usd_val in buf:
        if ts >= cutoff:
            if side == "Buy":
                cvd += usd_val
            elif side == "Sell":
                cvd -= usd_val
    return cvd


async def process_tick(base, last_price):
    now = time.time()
    async with STATE_LOCK:
        if base in WATCHLIST:
            shelf = WATCHLIST[base]
            if last_price < shelf["low"]:
                del WATCHLIST[base]
                SPOT_CVD_HISTORY.pop(base, None)
                STATS["invalidated"] += 1
                log.info(f"❌ ИНВАЛИДАЦИЯ: {base} ушёл ниже полки ({last_price:.6g} < {shelf['low']:.6g})")
                return

            trigger_price = shelf["high"] * BREAKOUT_TOLERANCE
            if last_price >= trigger_price:
                spot_cvd = get_spot_cvd(base, now_ts=now)
                if spot_cvd >= SPOT_CVD_THRESHOLD_USD:
                    del WATCHLIST[base]
                    SPOT_CVD_HISTORY.pop(base, None)
                    STATS["entries"] += 1
                    ACTIVE_PUMPS[base] = {
                        "entry": last_price,
                        "max": last_price,
                        "stop": last_price * (1.0 - TRAILING_STOP_PCT),
                        "max_oi": shelf["current_oi"],
                        "last_price": last_price,
                    }
                    msg = (
                        f"🚀 <b>ВХОД (v38.0): {escape(base)}USDT</b>\n\n"
                        f"📈 <b>Цена:</b> {last_price:.6g}\n"
                        f"📦 <b>Полка high:</b> {shelf['high']:.6g}\n"
                        f"🟢 <b>Spot CVD ({SPOT_CVD_WINDOW_SEC // 60}м):</b> +${spot_cvd:,.0f}\n"
                        f"🛡 <b>Трейлинг-стоп:</b> -{TRAILING_STOP_PCT * 100:.1f}%"
                    )
                    log.info(f"🚀 ВХОД: {base} | price={last_price:.6g} | CVD=${spot_cvd:,.0f}")
                    asyncio.create_task(send_tg(msg))
                    return

        if base in ACTIVE_PUMPS:
            pos = ACTIVE_PUMPS[base]
            pos["last_price"] = last_price

            if last_price > pos["max"]:
                pos["max"] = last_price
                pos["stop"] = last_price * (1.0 - TRAILING_STOP_PCT)

            if last_price <= pos["stop"]:
                del ACTIVE_PUMPS[base]
                LAST_SIGNAL[base] = now
                STATS["exits"] += 1
                pnl_pct = ((last_price / pos["entry"]) - 1.0) * 100
                msg = (
                    f"🚨 <b>ВЫХОД ПО ТРЕЙЛИНГУ: {escape(base)}USDT</b>\n\n"
                    f"📉 <b>Цена выхода:</b> {last_price:.6g} (пик {pos['max']:.6g})\n"
                    f"💸 <b>Результат:</b> {pnl_pct:+.1f}%"
                )
                log.info(f"🚨 ВЫХОД (trailing): {base} | pnl={pnl_pct:+.1f}%")
                asyncio.create_task(send_tg(msg))


# ============================================================
# WEBSOCKET LOOPS
# ============================================================

async def ws_fut_manager(ws):
    global WS_FUT_SUBSCRIBED
    while not ws.closed:
        try:
            async with STATE_LOCK:
                current_targets = set(WATCHLIST.keys()) | set(ACTIVE_PUMPS.keys())

            new_subs = current_targets - WS_FUT_SUBSCRIBED
            to_unsub = WS_FUT_SUBSCRIBED - current_targets

            if new_subs:
                args = [f"tickers.{b}USDT" for b in new_subs]
                for i in range(0, len(args), 10):
                    await ws.send_json({"op": "subscribe", "args": args[i : i + 10]})
                    await asyncio.sleep(0.1)
                WS_FUT_SUBSCRIBED.update(new_subs)

            if to_unsub:
                args = [f"tickers.{b}USDT" for b in to_unsub]
                for i in range(0, len(args), 10):
                    await ws.send_json({"op": "unsubscribe", "args": args[i : i + 10]})
                    await asyncio.sleep(0.1)
                WS_FUT_SUBSCRIBED.difference_update(to_unsub)

            await asyncio.sleep(5)
        except Exception:
            await asyncio.sleep(5)


async def ws_spot_manager(ws):
    global WS_SPOT_SUBSCRIBED
    while not ws.closed:
        try:
            async with STATE_LOCK:
                current_targets = set(WATCHLIST.keys())

            new_subs = current_targets - WS_SPOT_SUBSCRIBED
            to_unsub = WS_SPOT_SUBSCRIBED - current_targets

            if new_subs:
                args = [f"publicTrade.{b}USDT" for b in new_subs]
                for i in range(0, len(args), 10):
                    await ws.send_json({"op": "subscribe", "args": args[i : i + 10]})
                    await asyncio.sleep(0.1)
                WS_SPOT_SUBSCRIBED.update(new_subs)

            if to_unsub:
                args = [f"publicTrade.{b}USDT" for b in to_unsub]
                for i in range(0, len(args), 10):
                    await ws.send_json({"op": "unsubscribe", "args": args[i : i + 10]})
                    await asyncio.sleep(0.1)
                WS_SPOT_SUBSCRIBED.difference_update(to_unsub)

            await asyncio.sleep(5)
        except Exception:
            await asyncio.sleep(5)


async def bybit_fut_ws_loop():
    global WS_FUT_SUBSCRIBED
    while True:
        try:
            async with SESSION.ws_connect(BYBIT_WS_FUT, heartbeat=20) as ws:
                WS_FUT_SUBSCRIBED = set()
                mgr_task = asyncio.create_task(ws_fut_manager(ws))
                try:
                    async for msg in ws:
                        if msg.type == WSMsgType.TEXT:
                            payload = json.loads(msg.data)
                            topic = payload.get("topic", "")
                            data = payload.get("data")
                            if not data or not topic.startswith("tickers."):
                                continue

                            base = norm(topic.split(".")[-1])
                            items = data if isinstance(data, list) else [data]
                            for ticker in items:
                                if not isinstance(ticker, dict):
                                    continue
                                last_price = num(ticker.get("lastPrice"))
                                if last_price > 0:
                                    await process_tick(base, last_price)
                finally:
                    mgr_task.cancel()
        except Exception as e:
            log.error(f"Fut WS Error: {e}")
            await asyncio.sleep(5)


async def bybit_spot_ws_loop():
    global WS_SPOT_SUBSCRIBED
    while True:
        try:
            async with SESSION.ws_connect(BYBIT_WS_SPOT, heartbeat=20) as ws:
                WS_SPOT_SUBSCRIBED = set()
                mgr_task = asyncio.create_task(ws_spot_manager(ws))
                try:
                    async for msg in ws:
                        if msg.type == WSMsgType.TEXT:
                            payload = json.loads(msg.data)
                            topic = payload.get("topic", "")
                            data = payload.get("data")
                            if not data or not topic.startswith("publicTrade."):
                                continue

                            base = norm(topic.split(".")[-1])
                            trades = data if isinstance(data, list) else [data]
                            now_ts = time.time()
                            for trade in trades:
                                if not isinstance(trade, dict):
                                    continue
                                usd_val = num(trade.get("v")) * num(trade.get("p"))
                                if usd_val >= MIN_WHALE_TRADE_USD:
                                    side = trade.get("S")
                                    if side in ("Buy", "Sell"):
                                        SPOT_CVD_HISTORY[base].append((now_ts, side, usd_val))
                                        STATS["spot_trades"] += 1
                finally:
                    mgr_task.cancel()
        except Exception as e:
            log.error(f"Spot WS Error: {e}")
            await asyncio.sleep(5)


# ============================================================
# WEB APP & LIFECYCLE
# ============================================================

async def index(req):
    now_ts = time.time()
    async with STATE_LOCK:
        watch_lines = [
            f"  - {b}USDT: high={v['high']:.6g}, low={v['low']:.6g}, "
            f"OI+{v['oi_growth']:.1f}%, fund={v['funding']*100:.3f}%, "
            f"SpotCVD=${get_spot_cvd(b, now_ts):,.0f}"
            for b, v in WATCHLIST.items()
        ]
        active_lines = [
            f"  - {b}USDT: entry={v['entry']:.6g}, last={v['last_price']:.6g}, "
            f"max={v['max']:.6g}, stop={v['stop']:.6g}"
            for b, v in ACTIVE_PUMPS.items()
        ]

    header = (
        f"v38.0 | Scans: {STATS['scans']} | ShelvesFound: {STATS['shelves']} | "
        f"Watch: {len(watch_lines)} | Active: {len(active_lines)} | "
        f"Entries: {STATS['entries']} | Exits: {STATS['exits']} | "
        f"Invalidated: {STATS['invalidated']} | SpotTrades: {STATS['spot_trades']}"
    )
    body = [header]
    if watch_lines:
        body.append("\nWATCHLIST:")
        body.extend(watch_lines)
    if active_lines:
        body.append("\nACTIVE_PUMPS:")
        body.extend(active_lines)

    return web.Response(text="\n".join(body), content_type="text/plain")


async def start(app):
    global SESSION
    SESSION = aiohttp.ClientSession()
    app["scan_task"] = asyncio.create_task(scanner_loop())
    app["ws_fut_task"] = asyncio.create_task(bybit_fut_ws_loop())
    app["ws_spot_task"] = asyncio.create_task(bybit_spot_ws_loop())
    app["oi_task"] = asyncio.create_task(oi_tracker_loop())
    await send_tg(
        "👑 <b>v38.0 (с диагностикой скана) запущен.</b>\n"
        "Полка 6ч (1h) + Bitget фильтр + Spot CVD + умный выход по OI и трейлингу."
    )


async def stop(app):
    for task_name in ("scan_task", "ws_fut_task", "ws_spot_task", "oi_task"):
        t = app.get(task_name)
        if t:
            t.cancel()
    if SESSION:
        await SESSION.close()


app = web.Application()
app.router.add_get("/", index)
app.router.add_get("/health", index)
app.on_startup.append(start)
app.on_cleanup.append(stop)

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=PORT)
