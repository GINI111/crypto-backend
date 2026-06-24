"""
crypto_signals 后端服务
────────────────────────────────────────────
功能：
  · 每 15 秒从 Binance 拉取 BTC/ETH K 线
  · 实时计算多空信号（与前端相同的 5 条逻辑）
  · 信号触发（≥4分）时写入 signal_history.json（最多保留 200 条）
  · 提供 REST API + WebSocket，前端随时连接读取

启动：
    pip install fastapi uvicorn aiohttp websockets
    python signal_server.py

前端在浏览器打开 crypto_signals.html 即可，
服务关闭期间信号仍在积累，重新打开前端后历史记录完整呈现。
"""

import asyncio
import json
import logging
import math
import os
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Optional

import aiohttp
import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

# ─────────────────────────────────────────────
#  CONFIG
# ─────────────────────────────────────────────
SYMBOLS        = ["BTC", "ETH", "SOL"]   # 监控的币种
TIMEFRAMES     = ["5m", "15m", "1h", "4h"]
DEFAULT_TF     = "15m"
POLL_INTERVAL  = 15
KLINE_LIMIT    = 1500
MAX_HISTORY    = 200
HISTORY_FILE   = Path("signal_history.json")
HOST           = "0.0.0.0"
PORT           = int(os.environ.get("PORT", 8765))
SIGNAL_THRESH  = 3           # ≥3 分就记录（前端开仓仍需≥4分）

# ─────────────────────────────────────────────
#  TELEGRAM 配置（填入后自动推送信号）
# ─────────────────────────────────────────────
TG_TOKEN   = os.environ.get("TG_TOKEN",   "")   # 也可以直接写 "你的token"
TG_CHAT_ID = os.environ.get("TG_CHAT_ID", "")   # 也可以直接写 "你的chat_id"

CST = timezone(timedelta(hours=8))
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("signal_server")

# ─────────────────────────────────────────────
#  Telegram 推送
# ─────────────────────────────────────────────
async def tg_send(text: str):
    if not TG_TOKEN or not TG_CHAT_ID:
        return
    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    payload = {"chat_id": TG_CHAT_ID, "text": text, "parse_mode": "HTML"}
    try:
        async with aiohttp.ClientSession() as s:
            async with s.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=10)) as r:
                if r.status != 200:
                    log.warning("TG 推送失败: %d", r.status)
    except Exception as e:
        log.warning("TG 推送异常: %s", e)

# ─────────────────────────────────────────────
#  State
# ─────────────────────────────────────────────
# latest_data[symbol][tf] = {closes, highs, lows, ema7, ema25, rsi, macd_hist, n, ...}
latest_data: dict = {}
signal_history: list = []          # [{side,symbol,tf,score,price,conds,time,strong}]
connected_clients: list[WebSocket] = []

# track last score to detect transitions
last_scores: dict = {}             # key = f"{sym}_{tf}_{side}" → int

# ─────────────────────────────────────────────
#  Persistence
# ─────────────────────────────────────────────
def load_history():
    global signal_history
    if HISTORY_FILE.exists():
        try:
            signal_history = json.loads(HISTORY_FILE.read_text())
            log.info("已加载历史记录 %d 条", len(signal_history))
        except Exception as e:
            log.warning("历史文件读取失败: %s", e)
            signal_history = []

def save_history():
    try:
        HISTORY_FILE.write_text(json.dumps(signal_history, ensure_ascii=False, indent=2))
    except Exception as e:
        log.warning("历史写入失败: %s", e)

def add_history_entry(entry: dict):
    global signal_history
    signal_history.insert(0, entry)
    if len(signal_history) > MAX_HISTORY:
        signal_history = signal_history[:MAX_HISTORY]
    save_history()

# ─────────────────────────────────────────────
#  Indicators
# ─────────────────────────────────────────────
def calc_atr(highs, lows, closes, period=14):
    if len(closes) < period + 1:
        return None
    trs = []
    for i in range(1, len(closes)):
        tr = max(highs[i]-lows[i], abs(highs[i]-closes[i-1]), abs(lows[i]-closes[i-1]))
        trs.append(tr)
    return sum(trs[-period:]) / period

def calc_ema(data: list[float], period: int) -> list[float]:
    k = 2 / (period + 1)
    ema = [data[0]]
    for v in data[1:]:
        ema.append(v * k + ema[-1] * (1 - k))
    return ema

def calc_rsi(closes: list[float], period: int = 14) -> list[Optional[float]]:
    gains, losses = [], []
    for i in range(1, len(closes)):
        d = closes[i] - closes[i - 1]
        gains.append(max(d, 0))
        losses.append(max(-d, 0))
    # Prepend one extra None so len(rsi) == len(closes)
    rsi: list[Optional[float]] = [None] * period   # indices 0..period-1 are None
    ag = sum(gains[:period]) / period
    al = sum(losses[:period]) / period
    rsi.append(100 if al == 0 else 100 - 100 / (1 + ag / al))
    for i in range(period, len(gains)):
        ag = (ag * (period - 1) + gains[i]) / period
        al = (al * (period - 1) + losses[i]) / period
        rsi.append(100 if al == 0 else 100 - 100 / (1 + ag / al))
    return rsi

def calc_macd(closes: list[float]):
    e12 = calc_ema(closes, 12)
    e26 = calc_ema(closes, 26)
    ml  = [a - b for a, b in zip(e12, e26)]
    sig = calc_ema(ml, 9)
    hist = [a - b for a, b in zip(ml, sig)]
    return ml, sig, hist

# ─────────────────────────────────────────────
#  Signal Logic (mirrors frontend JS)
# ─────────────────────────────────────────────
def eval_conditions(closes, highs, lows, ema7, ema25, rsi, hist, n, side):
    """Returns list of 5 condition results [{score, partial, name}]"""
    rsi_len = len(rsi)
    def rv(i):
        if i < 0 or i >= rsi_len or rsi[i] is None:
            return 50.0
        return rsi[i]

    if side == "buy":
        # C1: EMA7 > EMA25
        c1 = ema7[n] > ema25[n]

        # C2: EMA25 slope ≥ 0
        slope25 = (ema25[n] - ema25[n - 3]) / 3
        c2 = slope25 >= 0
        c2p = slope25 > -ema25[n] * 0.0005

        # C3: price in low zone + MACD hist rising ≥2 bars
        lb = 60
        avg_low = sum(lows[max(0,n-lb):n+1]) / lb
        in_low  = closes[n] < avg_low * 1.005
        hrc = 0
        for i in range(n, max(n-5, 0), -1):
            if hist[i] > hist[i-1]: hrc += 1
            else: break
        prev_min = min(lows[max(0,n-lb*2):n-lb]) if n >= lb*2 else closes[0]
        rec_min  = min(lows[max(0,n-lb):n+1])
        prev_hmin = min((v for v in hist[max(0,n-lb*2):n-lb] if v is not None), default=0)
        rec_hmin  = min((v for v in hist[max(0,n-lb):n+1]   if v is not None), default=0)
        c3 = (rec_min <= prev_min * 1.002 or in_low) and hrc >= 2 and rec_hmin >= prev_hmin
        c3p = hrc >= 1 and in_low

        # C4: RSI was <45, now recovering
        rwin = [v for v in rsi[max(0,n-10):n+1] if v is not None]
        had45 = any(v < 45 for v in rwin)
        c4 = had45 and rv(n) > rv(n-2) and rv(n) < 55
        c4p = rv(n) < 50 and rv(n) > rv(n-1)

        # C5: close breaks prev high
        c5  = closes[n] > highs[n-1]
        c5p = closes[n] >= highs[n-1] * 0.998

        conds = [
            {"name": "EMA7>EMA25",       "score": 1 if c1  else 0, "partial": False},
            {"name": "EMA25不下行",       "score": 1 if c2  else 0, "partial": c2p and not c2},
            {"name": "MACD底背离≥2根",   "score": 1 if c3  else 0, "partial": c3p and not c3},
            {"name": "RSI<45后回升",      "score": 1 if c4  else 0, "partial": c4p and not c4},
            {"name": "收盘突破前高",       "score": 1 if c5  else 0, "partial": c5p and not c5},
        ]

    else:  # sell
        # C1: EMA7 < EMA25
        c1 = ema7[n] < ema25[n]

        # C2: EMA25 slope ≤ 0
        slope25 = (ema25[n] - ema25[n - 3]) / 3
        c2 = slope25 <= 0
        c2p = slope25 < ema25[n] * 0.0005

        # C3: price in high zone + MACD hist falling ≥2 bars
        lb = 60
        avg_high = sum(highs[max(0,n-lb):n+1]) / lb
        in_high  = closes[n] > avg_high * 0.995
        hfc = 0
        for i in range(n, max(n-5, 0), -1):
            if hist[i] < hist[i-1]: hfc += 1
            else: break
        prev_max = max(highs[max(0,n-lb*2):n-lb]) if n >= lb*2 else closes[0]
        rec_max  = max(highs[max(0,n-lb):n+1])
        prev_hmax = max((v for v in hist[max(0,n-lb*2):n-lb] if v is not None), default=0)
        rec_hmax  = max((v for v in hist[max(0,n-lb):n+1]   if v is not None), default=0)
        c3 = (rec_max >= prev_max * 0.998 or in_high) and hfc >= 2 and rec_hmax <= prev_hmax
        c3p = hfc >= 1 and in_high

        # C4: RSI was >55, now falling
        rwin = [v for v in rsi[max(0,n-10):n+1] if v is not None]
        had55 = any(v > 55 for v in rwin)
        c4 = had55 and rv(n) < rv(n-2) and rv(n) > 45
        c4p = rv(n) > 50 and rv(n) < rv(n-1)

        # C5: close breaks prev low
        c5  = closes[n] < lows[n-1]
        c5p = closes[n] <= lows[n-1] * 1.002

        conds = [
            {"name": "EMA7<EMA25",       "score": 1 if c1  else 0, "partial": False},
            {"name": "EMA25不上行",       "score": 1 if c2  else 0, "partial": c2p and not c2},
            {"name": "MACD顶背离≥2根",   "score": 1 if c3  else 0, "partial": c3p and not c3},
            {"name": "RSI>55后回落",      "score": 1 if c4  else 0, "partial": c4p and not c4},
            {"name": "收盘跌破前低",       "score": 1 if c5  else 0, "partial": c5p and not c5},
        ]

    return conds

def build_tg_msg(entry: dict) -> str:
    side    = entry["side"]
    symbol  = entry["symbol"]
    tf      = entry["tf"]
    score   = entry["score"]
    price   = entry["price"]
    strong  = entry.get("strong", False)
    t       = entry.get("time", "")
    atr     = entry.get("atr")
    conds   = entry.get("conds", [])
    cond_names_buy  = ["趋势EMA","均线斜率","MACD底背离","RSI超卖","突破前高"]
    cond_names_sell = ["趋势EMA","均线斜率","MACD顶背离","RSI超买","跌破前低"]
    names   = cond_names_buy if side == "buy" else cond_names_sell
    cond_str = "  ".join(
        f"{'✅' if hit else '❌'}{name}"
        for hit, name in zip(conds, names)
    )
    is_btc  = symbol == "BTC"
    price_str = f"${price:,.0f}" if is_btc else f"${price:,.2f}"
    atr_str = (f"${atr:,.0f}" if is_btc else f"${atr:.4f}") if atr else "—"
    icon    = ("🚀" if side == "buy" else "🔻") if strong else ("✅" if side == "buy" else "⚠️")
    dir_cn  = "强烈多头开仓" if side == "buy" and strong else \
              "多头开仓信号" if side == "buy" else \
              "强烈空头开仓" if strong else "空头开仓信号"
    return (
        f"{icon} <b>{dir_cn}</b>\n"
        f"━━━━━━━━━━━━━━\n"
        f"币种：<b>{symbol}/USDT</b>  周期：{tf}\n"
        f"评分：<b>{score}/5</b>  {'⭐强烈信号' if strong else ''}\n"
        f"入场价：<b>{price_str}</b>\n"
        f"ATR：{atr_str}\n"
        f"━━━━━━━━━━━━━━\n"
        f"{cond_str}\n"
        f"━━━━━━━━━━━━━━\n"
        f"⏱ {t}（北京时间）"
    )

def check_signal(symbol, tf, closes, highs, lows, ema7, ema25, rsi, hist, n):
    """Check both buy and sell, record trigger and exit events."""
    for side in ("buy", "sell"):
        key = f"{symbol}_{tf}_{side}"
        conds = eval_conditions(closes, highs, lows, ema7, ema25, rsi, hist, n, side)
        score = sum(c["score"] for c in conds)
        prev  = last_scores.get(key, -1)
        price = closes[n]
        atr   = calc_atr(highs, lows, closes)
        now   = datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S")

        # ── 信号触发：新触发 or 评分升级 ──
        if score >= SIGNAL_THRESH and (prev < SIGNAL_THRESH or score > prev):
            strong = score == 5
            entry = {
                "id"     : f"{symbol}_{tf}_{side}_{int(datetime.now().timestamp()*1000)}",
                "side"   : side,
                "symbol" : symbol,
                "tf"     : tf,
                "score"  : score,
                "price"  : price,
                "conds"  : [c["score"] >= 1 for c in conds],
                "time"   : now,
                "strong" : strong,
                "status" : "active",   # active / exited
                "atr"    : round(atr, 4) if atr else None,
            }
            add_history_entry(entry)
            log.info("🔔 信号触发 %s %s %s %d/5  price=%.2f", side.upper(), symbol, tf, score, price)
            try:
                asyncio.create_task(broadcast({"type": "new_signal", "data": entry}))
                asyncio.create_task(tg_send(build_tg_msg(entry)))
            except RuntimeError:
                pass

        # ── 信号退出：之前触发过，现在跌回阈值以下 ──
        elif prev >= SIGNAL_THRESH and score < SIGNAL_THRESH:
            is_btc = symbol == "BTC"
            price_str = f"${price:,.0f}" if is_btc else f"${price:,.2f}"
            dir_cn = "多头" if side == "buy" else "空头"

            # 在历史记录中把最近同方向的 active 条目标记为 exited
            for entry in signal_history:
                if (entry.get("symbol") == symbol and
                    entry.get("tf") == tf and
                    entry.get("side") == side and
                    entry.get("status") == "active"):
                    entry["status"] = "exited"
                    entry["exit_time"]  = now
                    entry["exit_price"] = price
                    save_history()
                    try:
                        asyncio.create_task(broadcast({"type": "signal_exit", "data": entry}))
                    except RuntimeError:
                        pass
                    log.info("📤 信号退出 %s %s %s  exit_price=%.2f", side.upper(), symbol, tf, price)
                    tg_text = (
                        f"📤 <b>{dir_cn}信号退出</b>\n"
                        f"━━━━━━━━━━━━━━\n"
                        f"币种：<b>{symbol}/USDT</b>  周期：{tf}\n"
                        f"退出评分：<b>{score}/5</b>（低于阈值）\n"
                        f"退出价格：<b>{price_str}</b>\n"
                        f"━━━━━━━━━━━━━━\n"
                        f"⏱ {now}（北京时间）"
                    )
                    try:
                        asyncio.create_task(tg_send(tg_text))
                    except RuntimeError:
                        pass
                    break

        last_scores[key] = score

# ─────────────────────────────────────────────
#  Binance Data Fetcher
# ─────────────────────────────────────────────
BINANCE_URL = "https://api.binance.com/api/v3/klines"

async def fetch_klines(session: aiohttp.ClientSession, symbol: str, tf: str) -> dict | None:
    params = {"symbol": symbol + "USDT", "interval": tf, "limit": KLINE_LIMIT}
    try:
        async with session.get(BINANCE_URL, params=params, timeout=aiohttp.ClientTimeout(total=15)) as r:
            if r.status != 200:
                log.warning("Binance %s %s → HTTP %d", symbol, tf, r.status)
                return None
            raw = await r.json()
            if not isinstance(raw, list) or len(raw) < 50:
                return None
            opens  = [float(k[1]) for k in raw]
            highs  = [float(k[2]) for k in raw]
            lows   = [float(k[3]) for k in raw]
            closes = [float(k[4]) for k in raw]
            times  = [int(k[0]) // 1000 for k in raw]
            ema7   = calc_ema(closes, 7)
            ema25  = calc_ema(closes, 25)
            rsi    = calc_rsi(closes, 14)
            ml, sig, hist = calc_macd(closes)
            n = len(closes) - 1
            return {
                "symbol": symbol, "tf": tf,
                "opens": opens, "highs": highs, "lows": lows,
                "closes": closes, "times": times,
                "ema7": ema7, "ema25": ema25,
                "rsi": rsi, "macd_ml": ml, "macd_sig": sig, "macd_hist": hist,
                "n": n,
                "price": closes[n],
                "updated": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
            }
    except Exception as e:
        log.warning("fetch_klines %s %s error: %s", symbol, tf, e)
        return None

async def poll_loop():
    """Background task: fetch data for all symbols × timeframes every POLL_INTERVAL seconds."""
    async with aiohttp.ClientSession() as session:
        while True:
            for symbol in SYMBOLS:
                for tf in TIMEFRAMES:
                    data = await fetch_klines(session, symbol, tf)
                    if data:
                        latest_data.setdefault(symbol, {})[tf] = data
                        check_signal(
                            symbol, tf,
                            data["closes"], data["highs"], data["lows"],
                            data["ema7"], data["ema25"],
                            data["rsi"], data["macd_hist"],
                            data["n"],
                        )
                    await asyncio.sleep(0.3)   # rate-limit spacing

            # Broadcast latest state to all connected clients
            await broadcast({"type": "state_update", "data": build_state_snapshot()})
            log.info("轮询完成，已连接客户端: %d", len(connected_clients))
            await asyncio.sleep(POLL_INTERVAL)

def build_state_snapshot():
    """Compact snapshot sent to frontend on each update."""
    snap = {}
    for sym in SYMBOLS:
        snap[sym] = {}
        for tf in TIMEFRAMES:
            d = latest_data.get(sym, {}).get(tf)
            if not d:
                continue
            n = d["n"]
            snap[sym][tf] = {
                "price"   : d["closes"][n],
                "rsi"     : d["rsi"][n],
                "macd_hist": d["macd_hist"][n],
                "ema7"    : d["ema7"][n],
                "ema25"   : d["ema25"][n],
                "updated" : d["updated"],
                # scores
                "buy_score" : last_scores.get(f"{sym}_{tf}_buy",  0),
                "sell_score": last_scores.get(f"{sym}_{tf}_sell", 0),
            }
    return snap

# ─────────────────────────────────────────────
#  WebSocket broadcast
# ─────────────────────────────────────────────
async def broadcast(msg: dict):
    dead = []
    for ws in connected_clients:
        try:
            await ws.send_text(json.dumps(msg, ensure_ascii=False))
        except Exception:
            dead.append(ws)
    for ws in dead:
        connected_clients.remove(ws)

# ─────────────────────────────────────────────
#  FastAPI app
# ─────────────────────────────────────────────
app = FastAPI(title="Crypto Signal Server")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.on_event("startup")
async def startup():
    load_history()
    asyncio.create_task(poll_loop())
    asyncio.create_task(keepalive_ping())
    log.info("服务启动 → ws://localhost:%d/ws  API: http://localhost:%d", PORT, PORT)

async def keepalive_ping():
    """Ping self every 10 min to prevent Render free tier from sleeping."""
    await asyncio.sleep(60)   # wait for server to fully start
    app_url = os.environ.get("RENDER_EXTERNAL_URL", "")
    if not app_url:
        return   # not on Render, skip
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                async with session.get(f"{app_url}/api/state", timeout=aiohttp.ClientTimeout(total=10)) as r:
                    log.info("Keepalive ping → %d", r.status)
            except Exception as e:
                log.warning("Keepalive ping failed: %s", e)
            await asyncio.sleep(600)   # every 10 minutes

@app.get("/api/debug")
async def get_debug():
    """Show current scores for all symbol/tf/side combinations"""
    result = {}
    for key, score in last_scores.items():
        result[key] = score
    return JSONResponse({
        "last_scores": result,
        "history_count": len(signal_history),
        "signal_thresh": SIGNAL_THRESH,
        "latest_data": {
            sym: {
                tf: {
                    "price": latest_data[sym][tf]["closes"][-1],
                    "updated": latest_data[sym][tf]["updated"]
                }
                for tf in latest_data.get(sym, {})
            }
            for sym in latest_data
        }
    })

@app.post("/api/history/sync")
async def sync_history(request: Request):
    """Frontend pushes its localStorage history to backend for recovery after restart"""
    try:
        data = await request.json()
        if isinstance(data, list) and len(data) > 0:
            global signal_history
            if len(signal_history) == 0:  # only restore if backend has nothing
                signal_history = data[:MAX_HISTORY]
                save_history()
                log.info("从前端恢复历史记录 %d 条", len(signal_history))
                return JSONResponse({"ok": True, "restored": len(signal_history)})
        return JSONResponse({"ok": True, "restored": 0})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=400)

@app.get("/api/history")
async def get_history(limit: int = 50):
    return JSONResponse(signal_history[:limit])

@app.get("/api/state")
async def get_state():
    return JSONResponse(build_state_snapshot())

@app.get("/api/klines/{symbol}/{tf}")
async def get_klines(symbol: str, tf: str):
    symbol = symbol.upper()
    d = latest_data.get(symbol, {}).get(tf)
    if not d:
        return JSONResponse({"error": "not ready"}, status_code=404)
    # Return slim payload for frontend chart (last 500 bars)
    n = d["n"]
    start = max(0, n - 499)
    return JSONResponse({
        "symbol": symbol, "tf": tf,
        "times" : d["times"][start:],
        "opens" : d["opens"][start:],
        "highs" : d["highs"][start:],
        "lows"  : d["lows"][start:],
        "closes": d["closes"][start:],
        "ema7"  : d["ema7"][start:],
        "ema25" : d["ema25"][start:],
        "rsi"   : d["rsi"][start:],
        "macd_hist": d["macd_hist"][start:],
        "macd_ml"  : d["macd_ml"][start:],
        "macd_sig" : d["macd_sig"][start:],
        "updated": d["updated"],
    })

@app.delete("/api/history")
async def clear_history():
    global signal_history
    signal_history = []
    save_history()
    return {"ok": True}

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    connected_clients.append(ws)
    log.info("WS 客户端连接，当前 %d 个", len(connected_clients))
    # Send current state immediately on connect
    try:
        await ws.send_text(json.dumps({
            "type": "init",
            "state"  : build_state_snapshot(),
            "history": signal_history[:MAX_HISTORY],
        }, ensure_ascii=False))
        while True:
            await ws.receive_text()   # keep-alive
    except WebSocketDisconnect:
        connected_clients.remove(ws)
        log.info("WS 客户端断开，剩余 %d 个", len(connected_clients))

if __name__ == "__main__":
    uvicorn.run(app, host=HOST, port=PORT, log_level="info")
