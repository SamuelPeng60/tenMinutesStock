"""
台指期看盤後端（免 API 版）：期交所公開資料 → 1 分 K + WebSocket 即時推播

執行（不需要帳號與金鑰）：
    pip install fastapi "uvicorn[standard]"
    uvicorn server_taifex:app --host 0.0.0.0 --port 8000
    瀏覽器開 http://<你的主機>:8000/

和 server.py（Shioaji 版）提供相同的 /api/kbars 與 /ws，前端 index.html 共用。

資料來源（都是期交所公開資料）：
1. 最近一個日盤與夜盤：行情資訊網的 1 分 K（getChartData1M）。啟動時抓，約 0.5 秒。
2. 日 K：期交所每日交易行情，最近 4 個月同時抓，回傳最近 50 根。啟動時抓，約 1.5 秒。
3. 更早的 1 分 K：期交所「前 30 個交易日期貨每筆成交資料」下載檔，一個檔約 5 秒，
   所以放在背景下載，補完再通知瀏覽器重新載入。存在 taifex_1m.json，之後只補新的日子。
4. 即時：每 2 秒抓一次行情資訊網報價推給瀏覽器；每分鐘再用 1 分 K 校正已收完的 K 棒高低點。

行情資訊網不是正式公開的 API，期交所改版就可能失效。

時間編碼與 server.py 相同：「台灣當地時間當成 UTC」的 epoch 秒。
K 棒時間一律用期交所的成交時間；畫面上的時鐘用期交所伺服器時間校正，不受本機時鐘誤差影響。
"""
import asyncio
import calendar
import datetime as dt
import email.utils
import io
import json
import os
import time
import urllib.parse
import urllib.request
import zipfile
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse

HERE = Path(__file__).parent
MIS = "https://mis.taifex.com.tw/futures/api/"
TICK_ZIP = "https://www.taifex.com.tw/file/taifex/Dailydownload/DailydownloadCSV/Daily_{:%Y_%m_%d}.zip"
DAILY_URL = "https://www.taifex.com.tw/cht/3/futDataDown"
UA = {"User-Agent": "Mozilla/5.0"}
POLL_SEC = float(os.getenv("TAIFEX_POLL_SEC", "2"))
DATA_FILE = HERE / "taifex_1m.json"
HIST_DAYS = 10       # 背景從逐筆成交檔補幾個交易日
HIST_LOOKBACK = 18   # 最多往前找幾個日曆天
HIST_WORKERS = 4     # 同時下載幾個檔
KEEP_DAYS = 21       # 存檔保留幾個日曆天
DAILY_COUNT = 50     # 日 K 回傳幾根
DAILY_MONTHS = 4     # 日 K 抓幾個月（含本月；50 個交易日約 2.5 個月）
STARTUP_TIMEOUT = 4  # 啟動時等期交所最多幾秒，超過就先開站

DAY_S, DAY_E, NIGHT_S, NIGHT_E = 8 * 60 + 45, 13 * 60 + 45, 15 * 60, 5 * 60

bars: list[dict] = []  # 1 分 K：{t,o,h,l,c,v}，t = 該分鐘起始，依時間排序
daily: dict[str, dict] = {}  # 日 K："YYYY-MM-DD"（交易日）→ {"day": {o,h,l,c,v}, "night": {...}}
clients: set[WebSocket] = set()
# ref：參考價（前一日結算價）；skew：期交所時間 − 本機時間（秒）
state = {"key": None, "vol": 0, "last_t": 0, "ref": None, "ref_t": -1, "skew": 0.0, "refreshed": 0.0,
         "bid": None, "ask": None, "px": None}  # 上一次取樣的最佳買賣價與成交價，用來推估買賣方向
# 本盤每次取樣的成交：{t,p,v,s}，s：1＝推估主動買、-1＝推估主動賣、0＝看不出來。換盤時清空
flow: list[dict] = []


# ---------------------------------------------------------------- 工具
def day_epoch(yyyymmdd: str) -> int:
    return calendar.timegm((int(yyyymmdd[:4]), int(yyyymmdd[4:6]), int(yyyymmdd[6:8]), 0, 0, 0))


def exch_now() -> float:
    """期交所時間（真正的 epoch 秒）。"""
    return time.time() + state["skew"]


def tw_now() -> dt.datetime:
    return dt.datetime.fromtimestamp(exch_now(), dt.timezone(dt.timedelta(hours=8)))


def clamp_close(sec: int) -> int:
    """收盤那一刻（13:45、05:00）的成交併入最後一根。"""
    return sec - 60 if (sec % 86400) // 60 in (DAY_E, NIGHT_E) else sec


def merge(new: list[dict], overwrite: bool = True) -> list[dict]:
    """把 new 依時間併進 bars，回傳實際有變動的 K 棒。overwrite=False 時只補沒有的分鐘。"""
    if not new:
        return []
    cur = {b["t"]: b for b in bars}
    changed = [b for b in new if (overwrite or b["t"] not in cur) and cur.get(b["t"]) != b]
    for b in changed:
        cur[b["t"]] = b
    bars[:] = sorted(cur.values(), key=lambda b: b["t"])
    return changed


def post(path: str, payload: dict) -> dict:
    req = urllib.request.Request(MIS + path, data=json.dumps(payload).encode(),
                                 headers={"Content-Type": "application/json", **UA})
    with urllib.request.urlopen(req, timeout=15) as r:
        d = json.load(r)
        date = r.headers.get("Date")
    if date:  # 用期交所伺服器時間校正本機時鐘（Date 只到秒，補 0.5 秒）
        state["skew"] = email.utils.parsedate_to_datetime(date).timestamp() + 0.5 - time.time()
    if d.get("RtCode") != "0":
        raise RuntimeError(f"{path} RtCode={d.get('RtCode')} {d.get('RtMsg')}")
    return d.get("RtData") or {}


def market_to_poll() -> str | None:
    """依期交所時間決定抓日盤('0')或夜盤('1')，前後多留幾分鐘。"""
    now = tw_now()
    m = now.hour * 60 + now.minute
    if DAY_S - 5 <= m <= DAY_E + 5:
        return "0"
    if m >= NIGHT_S - 5 or m <= NIGHT_E + 5:
        return "1"
    return None


# ---------------------------------------------------------------- 行情資訊網
def quote_list(mkt: str) -> list[dict]:
    return post("getQuoteList", {"MarketType": mkt, "SymbolType": "F", "KindID": "1", "CID": "TXF",
                                 "ExpireMonth": "", "RowSize": "全部", "PageNo": "", "SortColumn": "",
                                 "AscDesc": "A"}).get("QuoteList") or []


def expiry_key(sid: str):
    """TXFL6-F → (2026, 12)。月份代碼 A~L = 1~12 月，後面一碼是西元年尾數。"""
    code = sid.split("-")[0]
    month, digit = ord(code[3]) - 64, int(code[4])
    year = dt.date.today().year
    y = year - year % 10 + digit
    if y < year - 1:
        y += 10
    return (y, month)


def near_month(quotes: list[dict], need_price: bool = True) -> dict | None:
    fut = [q for q in quotes if len(q["SymbolID"].split("-")[0]) == 5 and (q.get("CLastPrice") or not need_price)]
    return min(fut, key=lambda q: expiry_key(q["SymbolID"])) if fut else None


def trade_time(q: dict, mkt: str) -> int | None:
    d, t = q.get("CDate"), q.get("CTime")
    if not d or not t or len(t) != 6:
        return None
    sec = day_epoch(d) + int(t[:2]) * 3600 + int(t[2:4]) * 60 + int(t[4:6])
    if mkt == "1" and int(t[:2]) < 15:  # 夜盤過午夜後 CDate 仍是開盤那天
        sec += 86400
    return clamp_close(sec)


def mis_1m(sid: str, mkt: str) -> list[dict]:
    """行情資訊網的 1 分 K。時間標在結束時間（084600 = 08:45~08:46），要往前移一分鐘。"""
    rd = post("getChartData1M", {"SymbolID": sid})
    d0 = (rd.get("Quote") or {}).get("CDate")
    if not d0:
        return []
    out: dict[int, dict] = {}
    for tm, o, h, l, c, v in rd.get("Ticks") or []:
        hh, mm = int(tm[:2]), int(tm[2:4])
        sec = day_epoch(d0) + hh * 3600 + mm * 60 - 60
        if mkt == "1" and hh < 15:
            sec += 86400
        sec = clamp_close(sec)
        # 收盤會多一列（例 046000 與 050000 都落在 04:59），後一列已包含前一列，直接取代
        out[sec] = {"t": sec, "o": float(o), "h": float(h), "l": float(l), "c": float(c), "v": int(v)}
    return list(out.values())


def fetch_recent(mkt: str):
    """某盤（日/夜）近月的報價 + 整盤 1 分 K。"""
    # 盤前（例如 13:45~15:00 的夜盤）報價已清空，但前一盤的 1 分 K 還查得到，所以不要求有成交價
    q = near_month(quote_list(mkt), need_price=False)
    if not q:
        return None, []
    return (q if q.get("CLastPrice") else None), mis_1m(q["SymbolID"], mkt)


async def refresh_recent() -> int:
    """抓最近一個夜盤與日盤的 1 分 K（兩個同時抓），並更新參考價。回傳變動的 K 棒數。"""
    results = await asyncio.gather(*(asyncio.to_thread(fetch_recent, m) for m in ("1", "0")),
                                   return_exceptions=True)
    n = 0
    for mkt, r in zip(("1", "0"), results):  # 先夜盤再日盤
        if isinstance(r, Exception):
            print("行情資訊網 1 分 K 失敗：", r)
            continue
        q, b = r
        n += len(merge(b))
        if q and q.get("CRefPrice"):  # 參考價取最近一盤的
            t = trade_time(q, mkt) or 0
            if t >= state["ref_t"]:
                state["ref_t"], state["ref"] = t, float(q["CRefPrice"])
    return n


# ---------------------------------------------------------------- 日 K（期交所每日交易行情）
def fetch_daily(start: dt.date, end: dt.date) -> dict[str, dict]:
    """期貨每日交易行情（一次最多查一個月）。夜盤（盤後）標在它所屬的交易日。"""
    body = urllib.parse.urlencode({"down_type": "1", "commodity_id": "TX", "commodity_id2": "",
                                   "queryStartDate": f"{start:%Y/%m/%d}",
                                   "queryEndDate": f"{end:%Y/%m/%d}"}).encode()
    req = urllib.request.Request(DAILY_URL, data=body, headers={
        "Content-Type": "application/x-www-form-urlencoded", **UA})
    with urllib.request.urlopen(req, timeout=15) as r:
        text = r.read().decode("big5", errors="replace")
    if not text.startswith("交易日期"):
        raise RuntimeError("期交所拒絕查詢")
    best: dict[tuple, tuple] = {}
    for line in text.splitlines()[1:]:
        f = [x.strip() for x in line.split(",")]
        if len(f) < 18 or f[1] != "TX" or "/" in f[2] or "-" in f[3:7]:
            continue
        sess = {"一般": "day", "盤後": "night"}.get(f[17])
        if not sess:
            continue
        key = (f[0].replace("/", "-"), sess)
        if key not in best or f[2] < best[key][0]:  # 近月 = 到期月份最小
            best[key] = (f[2], {"o": float(f[3]), "h": float(f[4]), "l": float(f[5]),
                                "c": float(f[6]), "v": int(f[9] or 0)})
    out: dict[str, dict] = {}
    for (d, sess), (_, bar) in best.items():
        out.setdefault(d, {})[sess] = bar
    return out


async def load_daily():
    """最近幾個日曆月同時抓。"""
    today = tw_now().date()
    ranges, y, m = [], today.year, today.month
    for _ in range(DAILY_MONTHS):
        end = min(dt.date(y + m // 12, m % 12 + 1, 1) - dt.timedelta(days=1), today)
        ranges.append((dt.date(y, m, 1), end))
        y, m = (y, m - 1) if m > 1 else (y - 1, 12)
    results = await asyncio.gather(*(asyncio.to_thread(fetch_daily, s, e) for s, e in ranges),
                                   return_exceptions=True)
    for (s, _), r in zip(ranges, results):
        if isinstance(r, Exception):
            print(f"日 K {s:%Y-%m} 失敗：", r)
        else:
            daily.update(r)


# ---------------------------------------------------------------- 逐筆成交下載檔（背景）
def tick_file_bars(date: dt.date) -> list[dict] | None:
    """下載某交易日的逐筆成交檔（含前一晚夜盤 + 當天日盤），組成近月 TX 的 1 分 K。"""
    req = urllib.request.Request(TICK_ZIP.format(date), headers=UA)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            raw = r.read()
    except Exception:
        return None
    if raw[:2] != b"PK":  # 假日或還沒公布：回傳的不是 zip
        return None
    z = zipfile.ZipFile(io.BytesIO(raw))
    text = z.read(z.namelist()[0]).decode("big5", errors="replace")

    sessions: dict[str, list] = {"night": [], "day": []}
    base_cache: dict[str, int] = {}
    for line in text.splitlines()[1:]:
        f = line.split(",")
        if len(f) < 6 or f[1].strip() != "TX":
            continue
        month = f[2].strip()
        if "/" in month:  # 價差單
            continue
        d, tm = f[0].strip(), f[3].strip()
        if d not in base_cache:
            base_cache[d] = day_epoch(d)
        hh, mm = int(tm[:2]), int(tm[2:4])
        sec = base_cache[d] + hh * 3600 + mm * 60
        sess = "day" if DAY_S <= hh * 60 + mm <= DAY_E else "night"
        sessions[sess].append((month, sec - sec % 60, float(f[4]), int(f[5])))

    out: dict[int, dict] = {}
    for trades in sessions.values():
        if not trades:
            continue
        near = min(m for m, *_ in trades)  # 該盤的近月合約
        for m, t, p, q in trades:  # 檔案依時間排序
            if m != near:
                continue
            t = clamp_close(t)
            b = out.get(t)
            if b:
                b["h"], b["l"], b["c"] = max(b["h"], p), min(b["l"], p), p
                b["v"] += q
            else:
                out[t] = {"t": t, "o": p, "h": p, "l": p, "c": p, "v": q}
    for b in out.values():
        b["v"] = round(b["v"] / 2)  # 檔案的成交量是買賣雙邊合計
    return list(out.values())


def have_session_data(date: dt.date) -> bool:
    """是否已有該交易日的日盤與前一晚夜盤（大致完整）。"""
    d0 = calendar.timegm(date.timetuple())
    prev = date - dt.timedelta(days=1)
    while prev.weekday() >= 5:  # 星期一的前一晚夜盤是上週五晚上
        prev -= dt.timedelta(days=1)
    p0 = calendar.timegm(prev.timetuple())
    day = sum(1 for b in bars if d0 + DAY_S * 60 <= b["t"] < d0 + DAY_E * 60)
    night = sum(1 for b in bars if p0 + NIGHT_S * 60 <= b["t"] < p0 + 86400 + NIGHT_E * 60)
    return day >= 250 and night >= 700


async def backfill_history():
    """背景補更早的 1 分 K；補完通知瀏覽器重新載入。"""
    today = tw_now().date()
    weekdays = [today - dt.timedelta(days=i) for i in range(HIST_LOOKBACK + 1)]
    weekdays = [d for d in weekdays if d.weekday() < 5][:HIST_DAYS + 3]  # 多留幾天給假日
    todo = [d for d in weekdays if not have_session_data(d)]
    if not todo:
        return
    print(f"背景下載 {len(todo)} 個交易日的逐筆成交檔…")
    sem = asyncio.Semaphore(HIST_WORKERS)

    async def one(d):
        async with sem:
            return d, await asyncio.to_thread(tick_file_bars, d)

    async def batch(days):
        got = 0
        for d, b in await asyncio.gather(*(one(d) for d in days)):
            if b:
                got += len(merge(b, overwrite=False))  # 行情資訊網的資料較新，不覆蓋
        save()  # 幾十毫秒；在主迴圈做，避免和即時更新同時改 bars
        if got:
            await broadcast({"reload": True})
        return got

    # 最新的一天先抓（盤前行情網查不到上一個夜盤，要靠它），讓畫面先更新；再補其餘的
    got = await batch(todo[:1]) + await batch(todo[1:])
    print(f"背景下載完成，新增 {got} 根 1 分 K（共 {len(bars)} 根）")


# ---------------------------------------------------------------- 即時
def apply_tick(t: int, p: float, v: int):
    mt = t - t % 60
    last = bars[-1] if bars else None
    if last and last["t"] == mt:
        last["h"], last["l"], last["c"] = max(last["h"], p), min(last["l"], p), p
        last["v"] += v
    elif not last or mt > last["t"]:
        bars.append({"t": mt, "o": p, "h": p, "l": p, "c": p, "v": v})


async def broadcast(msg: dict):
    text = json.dumps(msg)
    for ws in list(clients):
        try:
            await ws.send_text(text)
        except Exception:
            clients.discard(ws)


async def handle(quotes: list[dict], mkt: str):
    q = near_month(quotes)
    if not q:
        return
    t = trade_time(q, mkt)
    if t is None or t < state["last_t"]:
        return
    p, vol = float(q["CLastPrice"]), int(q.get("CTotalVolume") or 0)
    if q.get("CRefPrice") and float(q["CRefPrice"]) != state["ref"]:
        state["ref"], state["ref_t"] = float(q["CRefPrice"]), t
        await broadcast({"ref": state["ref"]})
    key = (q["SymbolID"], mkt, q["CDate"])
    if key != state["key"]:  # 新的盤或換月：以目前累計量當基準，不把整盤的量灌進一根
        print(f"追蹤 {q['SymbolID']}（{'日盤' if mkt == '0' else '夜盤'} {q['CDate']}）")
        state["key"], state["vol"] = key, vol
        state["bid"] = state["ask"] = state["px"] = None
        flow.clear()
    dv = max(vol - state["vol"], 0)
    state["vol"] = vol
    # 買賣方向（推估）：成交價碰到上一刻的賣價＝主動買、碰到買價＝主動賣；介於中間就看價格往上或往下
    side, bid, ask, px = 0, state["bid"], state["ask"], state["px"]
    if ask and p >= ask:
        side = 1
    elif bid and p <= bid:
        side = -1
    elif px:
        side = (p > px) - (p < px)
    state["bid"], state["ask"], state["px"] = (float(q.get("CBestBidPrice") or 0) or None,
                                               float(q.get("CBestAskPrice") or 0) or None, p)
    if dv == 0 and t == state["last_t"]:
        return  # 沒有新成交
    state["last_t"] = t
    apply_tick(t, p, dv)
    if dv:
        flow.append({"t": t, "p": p, "v": dv, "s": side})
    await broadcast({"t": t, "p": p, "v": dv, "s": side})


async def correct_bars():
    """用行情資訊網 1 分 K 校正已收完的 K 棒（2 秒取樣會漏掉中間的高低點）。"""
    if not state["key"]:
        return
    sid, mkt, _ = state["key"]
    live_min = state["last_t"] - state["last_t"] % 60
    fixed = [b for b in await asyncio.to_thread(mis_1m, sid, mkt) if b["t"] < live_min]
    changed = merge(fixed)
    if changed:
        await broadcast({"fix": changed})


def load():
    if DATA_FILE.exists():
        try:
            bars.extend(json.loads(DATA_FILE.read_text(encoding="utf-8")))
            bars.sort(key=lambda b: b["t"])
            print(f"載入存檔 {len(bars)} 根 1 分 K")
        except Exception as e:
            print("讀取存檔失敗：", e)


def save():
    if bars:
        cutoff = bars[-1]["t"] - KEEP_DAYS * 86400
        bars[:] = [b for b in bars if b["t"] >= cutoff]
    tmp = DATA_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(bars), encoding="utf-8")
    tmp.replace(DATA_FILE)


async def poll_once():
    mkt = market_to_poll()
    if mkt:
        await handle(await asyncio.to_thread(quote_list, mkt), mkt)
    return mkt


async def poller():
    loop = asyncio.get_running_loop()
    delay, last_save, last_fix = POLL_SEC, loop.time(), loop.time()
    while True:
        try:
            if await poll_once() is None:
                await asyncio.sleep(30)
                continue
            if loop.time() - last_fix > 60:
                last_fix = loop.time()
                await correct_bars()
            delay = POLL_SEC
        except Exception as e:
            delay = min(delay * 2, 60)  # 出錯就放慢，避免狂打期交所
            print(f"抓取失敗（{delay:.0f} 秒後重試）：{e}")
        if loop.time() - last_save > 60:
            save()  # 幾十毫秒；在主迴圈做，避免和即時更新同時改 bars
            last_save = loop.time()
        await asyncio.sleep(delay)


@asynccontextmanager
async def lifespan(app: FastAPI):
    t0 = time.time()
    load()
    try:  # 最近一盤的 1 分 K 與日 K 同時抓，最多等 STARTUP_TIMEOUT 秒
        await asyncio.wait_for(asyncio.gather(refresh_recent(), load_daily()), STARTUP_TIMEOUT)
    except asyncio.TimeoutError:
        print(f"期交所回應較慢，先開站（{STARTUP_TIMEOUT} 秒）")
    print(f"啟動完成 {time.time() - t0:.1f} 秒：{len(bars)} 根 1 分 K、{len(daily)} 根日 K")
    tasks = [asyncio.create_task(poller()), asyncio.create_task(backfill_history())]
    yield
    for t in tasks:
        t.cancel()
    save()


app = FastAPI(lifespan=lifespan)


@app.get("/")
def index():
    return FileResponse(HERE / "index.html")


@app.get("/api/kbars")
def kbars(days: int = 3):  # days 只為與 server.py 相容；回傳存檔內全部
    return JSONResponse(bars, headers={"X-Source": "taifex"})


@app.get("/api/quote")
def quote():
    return {"ref": state["ref"], "now": exch_now(), "poll": POLL_SEC}


@app.get("/api/flow")
def flow_list():
    """本盤每次取樣的成交量與推估方向（大單面板用；伺服器重開後從頭累積）。"""
    return flow


@app.get("/api/daily")
def daily_bars():
    """最近 DAILY_COUNT 個已收完日盤的交易日（今天的日 K 由前端用 1 分 K 自己組）。"""
    rows = [{"d": d, "t": day_epoch(d.replace("-", "")), **v}
            for d, v in sorted(daily.items()) if "day" in v]
    return rows[-DAILY_COUNT:]


@app.post("/api/refresh")
async def refresh():
    """立即更新：重抓最近一盤的 1 分 K 與報價。2 秒內重複按只算一次。"""
    if time.time() - state["refreshed"] > 2:
        state["refreshed"] = time.time()
        await refresh_recent()
        try:
            await poll_once()
        except Exception as e:
            print("立即更新失敗：", e)
    return {"ok": True}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        clients.discard(ws)
