"""
台指期看盤後端：Shioaji → REST(1 分 K 歷史) + WebSocket(即時 tick)

執行：
    export SJ_API_KEY=...  SJ_SECRET_KEY=...
    uvicorn server:app --host 127.0.0.1 --port 8000
    瀏覽器開 http://localhost:8000/
    （要讓區域網路其他裝置也能看，才改成 --host 0.0.0.0；網頁沒有密碼，同網路的人都能打開）

時間編碼：前後端一律使用「台灣當地時間當成 UTC」的 epoch 秒，
圖表直接顯示即為台灣時間，不必處理時區。

近月（m=1）與次月（m=2）同時訂閱：歷史用連續近月 TXFR1／連續次月 TXFR2，
API 用 ?m=1 或 ?m=2 選擇，WebSocket 訊息帶 "m" 欄位。
每分鐘檢查一次：近月過了結算時間（交割日 13:30）就自動改訂閱新的近月與次月，
並記下換月當下的新舊合約價差（rolls，只存在記憶體，重開會清空），讓前端把畫線跟著調整。
"""
import asyncio
import datetime as dt
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path

import shioaji as sj
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse

HERE = Path(__file__).parent
TW = dt.timezone(dt.timedelta(hours=8))

# Shioaji 1 分 K 的 ts 若標在「結束時間」(例 08:46 代表 08:45~08:46)，設 True 會往前移 60 秒。
# 第一次啟動請對照看盤軟體確認：日盤第一根應是 08:45。
KBAR_TS_IS_END = True

api = sj.Shioaji(simulation=os.getenv("SJ_SIMULATION", "0") == "1")
clients: set[WebSocket] = set()
queue: asyncio.Queue | None = None
loop: asyncio.AbstractEventLoop | None = None
MONTHS = (1, 2)  # 1＝近月、2＝次月
hist_contract = {}  # {1: TXFR1, 2: TXFR2}：連續近月／次月，歷史 K 線跨轉倉不斷
live_contract = {}  # {1: 實際近月合約, 2: 實際次月合約}，用來訂閱 tick
code_month = {}  # 合約代碼 → 1 或 2
last_px = {}  # 各月份最新成交價，用來算次月 − 近月價差
rolls = []  # 換月紀錄：{"t", "from", "to", "gap"}
SETTLE = dt.time(13, 30)  # 到期合約最後交易時間


def local_now() -> int:
    """台灣時間當 UTC 的 epoch 秒。"""
    return int(dt.datetime.now(TW).replace(tzinfo=dt.timezone.utc).timestamp())


def expired(c, now: dt.datetime) -> bool:
    d = dt.date.fromisoformat(str(c.delivery_date).replace("/", "-"))
    return d < now.date() or (d == now.date() and now.time() >= SETTLE)


def pick_months():
    now = dt.datetime.now(TW)
    txf = [c for c in api.Contracts.Futures.TXF if not c.code.endswith(("R1", "R2")) and not expired(c, now)]
    return sorted(txf, key=lambda c: c.delivery_date)[:len(MONTHS)]


def month_of(c) -> str | None:
    s = str(getattr(c, "delivery_month", "") or "")
    return s if len(s) == 6 else None


def subscribe_months():
    """訂閱目前的近月與次月；換月時退訂舊的、記下價差。"""
    global code_month
    new = dict(zip(MONTHS, pick_months()))
    old = dict(live_contract)
    if old and all(old.get(m) is not None and new.get(m) is not None and old[m].code == new[m].code for m in MONTHS):
        return
    if old.get(1) and new.get(1) and old[1].code != new[1].code:  # 換月：舊次月變成新近月
        if 1 in last_px and 2 in last_px:
            rolls.append({"t": local_now(), "from": month_of(old[1]), "to": month_of(new[1]),
                          "gap": round(last_px[2] - last_px[1], 1)})
        last_px.clear()
    old_codes, new_codes = {c.code for c in old.values()}, {c.code for c in new.values()}
    for c in old.values():  # 只動有變的合約（舊次月變成新近月的那個不必重訂）
        if c.code not in new_codes:
            api.quote.unsubscribe(c, quote_type=sj.constant.QuoteType.Tick, version=sj.constant.QuoteVersion.v1)
    for m, c in new.items():
        if c.code not in old_codes:
            api.quote.subscribe(c, quote_type=sj.constant.QuoteType.Tick, version=sj.constant.QuoteVersion.v1)
        print(f"{'近月' if m == 1 else '次月'} {c.code}（交割日 {c.delivery_date}）")
    live_contract.clear()
    live_contract.update(new)
    code_month = {c.code: m for m, c in new.items()}  # 整個換掉，接收成交的執行緒不會讀到一半


async def watch_rollover():
    while True:
        await asyncio.sleep(60)
        try:
            subscribe_months()
        except Exception as e:
            print("檢查換月失敗：", e)


def on_tick(exchange, tick):
    if getattr(tick, "simtrade", False):  # 開盤前試撮不算
        return
    m = code_month.get(tick.code)
    if not m:
        return
    t = int(tick.datetime.replace(tzinfo=dt.timezone.utc).timestamp())  # 台灣時間當 UTC
    last_px[m] = float(tick.close)
    msg = {"m": m, "t": t, "p": last_px[m], "v": int(tick.volume)}
    if loop and queue:
        loop.call_soon_threadsafe(queue.put_nowait, msg)


async def broadcaster():
    while True:
        msg = json.dumps(await queue.get())
        for ws in list(clients):
            try:
                await ws.send_text(msg)
            except Exception:
                clients.discard(ws)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global loop, queue, hist_contract, live_contract
    loop, queue = asyncio.get_running_loop(), asyncio.Queue()
    api.login(api_key=os.environ["SJ_API_KEY"], secret_key=os.environ["SJ_SECRET_KEY"],
              fetch_contract=True)
    hist_contract = {1: api.Contracts.Futures.TXF.TXFR1, 2: api.Contracts.Futures.TXF.TXFR2}
    api.quote.set_on_tick_fop_v1_callback(on_tick)
    subscribe_months()
    tasks = [asyncio.create_task(broadcaster()), asyncio.create_task(watch_rollover())]
    yield
    for t in tasks:
        t.cancel()
    api.logout()


app = FastAPI(lifespan=lifespan)


@app.get("/")
def index():
    return FileResponse(HERE / "index.html")


@app.get("/api/kbars")
def kbars(days: int = 3, m: int = 1):
    today = dt.datetime.now(TW).date()
    # 多抓幾天以跨過週末；end 加一天讓凌晨夜盤也包含進來
    start = today - dt.timedelta(days=days + 4)
    end = today + dt.timedelta(days=1)
    kb = api.kbars(hist_contract.get(m) or hist_contract[1], start=start.isoformat(), end=end.isoformat())
    shift = 60 if KBAR_TS_IS_END else 0
    out = [
        {"t": int(ts // 1_000_000_000) - shift, "o": o, "h": h, "l": l, "c": c, "v": int(v)}
        for ts, o, h, l, c, v in zip(kb.ts, kb.Open, kb.High, kb.Low, kb.Close, kb.Volume)
    ]
    return JSONResponse(out)


@app.get("/api/quote")
def quote(m: int = 1):
    c = live_contract.get(m) or live_contract[1]
    ref = getattr(c, "reference", None)  # 參考價（前一日結算價），算漲跌用
    sp = round(last_px[2] - last_px[1], 1) if 1 in last_px and 2 in last_px else None  # 畫線在次月時要加上的點數
    return {"ref": float(ref) if ref else None, "contract": month_of(c), "spread": sp,
            "near": month_of(live_contract.get(1)), "rolls": rolls}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    try:
        while True:
            await ws.receive_text()  # 只是保持連線
    except WebSocketDisconnect:
        clients.discard(ws)
