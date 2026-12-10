"""
台指期看盤後端：Shioaji → REST(1 分 K 歷史) + WebSocket(即時 tick)

執行：
    export SJ_API_KEY=...  SJ_SECRET_KEY=...
    uvicorn server:app --host 0.0.0.0 --port 8000
    瀏覽器開 http://<你的主機>:8000/

時間編碼：前後端一律使用「台灣當地時間當成 UTC」的 epoch 秒，
圖表直接顯示即為台灣時間，不必處理時區。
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
hist_contract = None  # TXFR1：連續近月，歷史 K 線跨轉倉不斷
live_contract = None  # 實際近月合約，用來訂閱 tick


def pick_near_month():
    txf = [c for c in api.Contracts.Futures.TXF if not c.code.endswith(("R1", "R2"))]
    return min(txf, key=lambda c: c.delivery_date)


def on_tick(exchange, tick):
    if getattr(tick, "simtrade", False):  # 開盤前試撮不算
        return
    t = int(tick.datetime.replace(tzinfo=dt.timezone.utc).timestamp())  # 台灣時間當 UTC
    msg = {"t": t, "p": float(tick.close), "v": int(tick.volume)}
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
    hist_contract = api.Contracts.Futures.TXF.TXFR1
    live_contract = pick_near_month()
    api.quote.set_on_tick_fop_v1_callback(on_tick)
    api.quote.subscribe(live_contract, quote_type=sj.constant.QuoteType.Tick,
                        version=sj.constant.QuoteVersion.v1)
    print(f"訂閱 {live_contract.code}（交割日 {live_contract.delivery_date}）")
    task = asyncio.create_task(broadcaster())
    yield
    task.cancel()
    api.logout()


app = FastAPI(lifespan=lifespan)


@app.get("/")
def index():
    return FileResponse(HERE / "index.html")


@app.get("/api/kbars")
def kbars(days: int = 3):
    today = dt.datetime.now(TW).date()
    # 多抓幾天以跨過週末；end 加一天讓凌晨夜盤也包含進來
    start = today - dt.timedelta(days=days + 4)
    end = today + dt.timedelta(days=1)
    kb = api.kbars(hist_contract, start=start.isoformat(), end=end.isoformat())
    shift = 60 if KBAR_TS_IS_END else 0
    out = [
        {"t": int(ts // 1_000_000_000) - shift, "o": o, "h": h, "l": l, "c": c, "v": int(v)}
        for ts, o, h, l, c, v in zip(kb.ts, kb.Open, kb.High, kb.Low, kb.Close, kb.Volume)
    ]
    return JSONResponse(out)


@app.get("/api/quote")
def quote():
    ref = getattr(live_contract, "reference", None)  # 參考價（前一日結算價），算漲跌用
    return {"ref": float(ref) if ref else None}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    try:
        while True:
            await ws.receive_text()  # 只是保持連線
    except WebSocketDisconnect:
        clients.discard(ws)
