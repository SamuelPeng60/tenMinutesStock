"""
台指期看盤後端（免 API 版）：期交所公開資料 → 1 分 K + WebSocket 即時推播

執行（不需要帳號與金鑰）：
    pip install fastapi "uvicorn[standard]"
    uvicorn server_taifex:app --host 127.0.0.1 --port 8000
    瀏覽器開 http://localhost:8000/
    （要讓區域網路其他裝置也能看，才改成 --host 0.0.0.0；網頁沒有密碼，同網路的人都能打開）

和 server.py（Shioaji 版）提供相同的 /api/kbars 與 /ws，前端 index.html 共用。

資料來源（都是期交所公開資料）：
1. 最近一個日盤與夜盤：行情資訊網的 1 分 K（getChartData1M）。啟動時抓，約 0.5 秒。
2. 日 K：期交所每日交易行情，最近 4 個月同時抓，回傳最近 50 根。啟動時抓，約 1.5 秒。
3. 更早的 1 分 K：期交所「前 30 個交易日期貨每筆成交資料」下載檔，一個檔約 5 秒，
   所以放在背景下載，補完再通知瀏覽器重新載入。存在 taifex_1m.json，之後只補新的日子。
4. 即時：每 2 秒抓一次行情資訊網報價推給瀏覽器；每分鐘再用 1 分 K 校正已收完的 K 棒高低點。
5. 長時間開著：每個交易日 15:30 後自動補當天的日 K 與逐筆檔（還沒公布就每小時再試）；電腦睡眠醒來會立刻補資料。

行情資訊網不是正式公開的 API，期交所改版就可能失效。

時間編碼與 server.py 相同：「台灣當地時間當成 UTC」的 epoch 秒。
K 棒時間一律用期交所的成交時間；畫面上的時鐘用期交所伺服器時間校正，不受本機時鐘誤差影響。

每根 1 分 K 帶 "k"（合約到期年月，例 "202612"），用來找出結算換月的時間點與新舊合約價差（rolls），
讓前端把畫線跟著換月調整。

近月（m=1）與次月（m=2）同時追蹤：每一盤依到期月份排序，第 1 個是近月、第 2 個是次月，
所以結算日之後會自動換到下一個月份（連續近月／連續次月）。各 API 用 ?m=1 或 ?m=2 選擇，
WebSocket 訊息帶 "m" 欄位。
"""
import asyncio
import calendar
import datetime as dt
import email.utils
import io
import json
import math
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse

HERE = Path(__file__).parent
MIS = "https://mis.taifex.com.tw/futures/api/"
TICK_ZIP = "https://www.taifex.com.tw/file/taifex/Dailydownload/DailydownloadCSV/Daily_{:%Y_%m_%d}.zip"
DAILY_URL = "https://www.taifex.com.tw/cht/3/futDataDown"
WWW_QUOTES = "https://www.taifex.com.tw/cht/quotesApi/getQuotes"  # 期交所首頁的商品行情表（備援）
UA = {"User-Agent": "Mozilla/5.0"}
POLL_SEC = float(os.getenv("TAIFEX_POLL_SEC", "2"))
QUOTE_TIMEOUT = 4  # 即時報價最多等幾秒，逾時就換備援
MIS_RETRY_SEC = 10  # 換到備援後，隔幾秒再試主要來源
DATA_FILE = HERE / "taifex_1m.json"
HIST_DAYS = 10       # 背景從逐筆成交檔補幾個交易日
HIST_LOOKBACK = 18   # 最多往前找幾個日曆天
HIST_WORKERS = 4     # 同時下載幾個檔
KEEP_DAYS = 21       # 存檔保留幾個日曆天
DAILY_COUNT = 50     # 日 K 回傳幾根
DAILY_MONTHS = 4     # 日 K 抓幾個月（含本月；50 個交易日約 2.5 個月）
STARTUP_TIMEOUT = 4  # 啟動時等期交所最多幾秒，超過就先開站
SRC_DOWN_SEC = 15    # 連續幾秒抓不到任何來源，就告訴瀏覽器「資料來源中斷」
PUBLISH_MIN = 15 * 60 + 30  # 當天的日 K 與逐筆檔大約這個時間之後才會公布
CATCH_UP_SEC = 3600  # 還沒公布時，隔多久再試一次

DAY_S, DAY_E, NIGHT_S, NIGHT_E = 8 * 60 + 45, 13 * 60 + 45, 15 * 60, 5 * 60

MONTHS = (1, 2)  # 1＝近月、2＝次月：依到期月份排第幾個


class Feed:
    """一個月份（近月或次月）的全部資料。"""

    def __init__(self, rank: int):
        self.rank = rank
        self.bars: list[dict] = []  # 1 分 K：{t,o,h,l,c,v}，t = 該分鐘起始，依時間排序
        self.daily: dict[str, dict] = {}  # 日 K："YYYY-MM-DD"（交易日）→ {"day": {o,h,l,c,v}, "night": {...}}
        # 本盤每次取樣的成交：{t,p,v,s}，s：1＝推估主動買、-1＝推估主動賣、0＝看不出來。換盤時清空
        self.flow: list[dict] = []
        self.key = None  # (SymbolID, 盤別, 日期)：換盤或換月就變
        self.sid, self.sid_t = None, -1  # 目前的合約代碼（例 TXFA7-F）與它最後一根 K 的時間
        self.vol, self.last_t, self.ref, self.ref_t = 0, 0, None, -1  # ref：參考價（前一日結算價）
        self.bid = self.ask = self.px = None  # 上一次取樣的最佳買賣價與成交價，用來推估買賣方向


feeds = {m: Feed(m) for m in MONTHS}
done_days: set[str] = set()  # 已下載過逐筆成交檔的交易日（YYYY-MM-DD）
# 結算換月：{新近月: {"t": 新近月第一根 K 的時間, "from": 舊近月, "gap": 換月前最後同一分鐘 新 − 舊 的價差}}
rolls: dict[str, dict] = {}
clients: set[WebSocket] = set()
# skew：期交所時間 − 本機時間（秒）；mis_down_until：行情資訊網連不上時，到這個時間前改用首頁行情
# src：資料來源狀態 ok（行情資訊網）／backup（首頁備援，只有近月）／down（都抓不到）；src_ok：最近一次抓到的時間
state = {"skew": 0.0, "refreshed": 0.0, "mis_down_until": 0.0, "src": "down", "src_ok": 0.0, "err": ""}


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


def merge(bars: list[dict], new: list[dict], overwrite: bool = True) -> list[dict]:
    """把 new 依時間併進 bars，回傳實際有變動的 K 棒。overwrite=False 時只補沒有的分鐘。"""
    if not new:
        return []
    cur = {b["t"]: b for b in bars}
    if not overwrite:  # 舊存檔的 K 棒沒有合約標記：補上（不算變動）
        for b in new:
            old = cur.get(b["t"])
            if old is not None and "k" not in old and "k" in b:
                old["k"] = b["k"]
    changed = [b for b in new if (overwrite or b["t"] not in cur) and cur.get(b["t"]) != b]
    for b in changed:
        cur[b["t"]] = b
    bars[:] = sorted(cur.values(), key=lambda b: b["t"])
    return changed


def post(path: str, payload: dict, timeout: float = 15) -> dict:
    req = urllib.request.Request(MIS + path, data=json.dumps(payload).encode(),
                                 headers={"Content-Type": "application/json", **UA})
    with urllib.request.urlopen(req, timeout=timeout) as r:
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
    m, wd = now.hour * 60 + now.minute, now.weekday()
    if wd == 6 or (wd == 5 and m > NIGHT_E + 5) or (wd == 0 and m < DAY_S - 5):  # 週六清晨夜盤收盤後 ~ 週一開盤前
        return None
    if DAY_S - 5 <= m <= DAY_E + 5:
        return "0"
    if m >= NIGHT_S - 5 or m <= NIGHT_E + 5:
        return "1"
    return None


def in_session(t: int) -> bool:
    m = t % 86400 // 60
    return DAY_S <= m < DAY_E or m >= NIGHT_S or m < NIGHT_E


def session_over(mkt: str) -> bool:
    """這一盤是否已經收盤超過一分鐘。"""
    now = tw_now()
    m = now.hour * 60 + now.minute
    return not DAY_S <= m <= DAY_E if mkt == "0" else NIGHT_E < m < NIGHT_S


def err_text(e: Exception) -> str:
    if isinstance(e, urllib.error.HTTPError):
        return f"期交所拒絕連線（HTTP {e.code}）" if e.code in (403, 429) else f"期交所回應 HTTP {e.code}"
    return str(e) or type(e).__name__


async def set_src(kind: str | None, err: Exception | None = None):
    """記錄資料來源狀態，有變化就通知瀏覽器。kind=None 表示這次抓取失敗。"""
    if kind:
        state["src_ok"], state["err"] = time.time(), ""
    else:
        state["err"] = err_text(err) if err else ""
        if time.time() - state["src_ok"] < SRC_DOWN_SEC:  # 偶爾失敗一次不算
            return
        kind = "down"
    if kind != state["src"]:
        state["src"] = kind
        await broadcast({"src": kind, "err": state["err"]})


# ---------------------------------------------------------------- 行情資訊網
def quote_list(mkt: str) -> list[dict]:
    return post("getQuoteList", {"MarketType": mkt, "SymbolType": "F", "KindID": "1", "CID": "TXF",
                                 "ExpireMonth": "", "RowSize": "全部", "PageNo": "", "SortColumn": "",
                                 "AscDesc": "A"}, timeout=QUOTE_TIMEOUT).get("QuoteList") or []


def www_quote_list(mkt: str) -> list[dict]:
    """行情資訊網掛掉時的備援：期交所首頁的商品行情表。只有近月的成交價與本盤累計量（沒有次月、買賣價、
    成交時間），轉成和 quote_list 一樣的格式，成交時間用現在的期交所時間。"""
    url = f"{WWW_QUOTES}?{int(time.time() * 1000)}&objId={'2' if mkt == '0' else '12'}"
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=10) as r:
        rows = json.load(r)
    tx = next((x for x in rows if re.fullmatch(r"TX\d{3}", x.get("contract", ""))), None)
    if not tx or not tx.get("price"):
        return []
    code = tx["contract"]  # TX017 → TXFA7-F
    now = tw_now()
    day = now.date() - dt.timedelta(days=1) if mkt == "1" and now.hour < 15 else now.date()
    price = tx["price"].replace(",", "")
    ref = None
    try:  # 參考價 = 成交價 − 漲跌（updown 跌時帶負號）
        ud = re.sub(r"[,+\s▲]", "", tx.get("updown") or "").replace("▼", "-").replace("−", "-")
        r = float(price) - float(ud) if ud else None
        ref = f"{r:.0f}" if r is not None and math.isfinite(r) and r > 0 else None  # 擋掉 nan、inf 這類字
    except ValueError:
        pass
    return [{"SymbolID": f"TXF{chr(64 + int(code[2:4]))}{code[4]}-F",
             "CLastPrice": price, "CRefPrice": ref, "fallback": True,
             "CTotalVolume": (tx.get("ttlvol") or "0").replace(",", ""),
             "CDate": f"{day:%Y%m%d}", "CTime": f"{now:%H%M%S}"}]


def expiry_key(sid: str):
    """TXFL6-F → (2026, 12)。月份代碼 A~L = 1~12 月，後面一碼是西元年尾數。"""
    code = sid.split("-")[0]
    month, digit = ord(code[3]) - 64, int(code[4])
    year = dt.date.today().year
    y = year - year % 10 + digit
    if y < year - 1:
        y += 10
    return (y, month)


def contract_month(sid: str | None) -> str | None:
    """TXFA7-F → "202701"。"""
    if not sid:
        return None
    y, m = expiry_key(sid)
    return f"{y}{m:02d}"


def pick_month(quotes: list[dict], rank: int, need_price: bool = True) -> dict | None:
    """依到期月份排序後的第 rank 個月份合約（1＝近月、2＝次月）。"""
    fut = sorted((q for q in quotes if len(q["SymbolID"].split("-")[0]) == 5),
                 key=lambda q: expiry_key(q["SymbolID"]))
    if len(fut) < rank:
        return None
    q = fut[rank - 1]
    return q if q.get("CLastPrice") or not need_price else None


def trade_time(q: dict, mkt: str) -> int | None:
    d, t = q.get("CDate"), q.get("CTime")
    if not d or not t or len(t) != 6:
        return None
    sec = day_epoch(d) + int(t[:2]) * 3600 + int(t[2:4]) * 60 + int(t[4:6])
    if mkt == "1" and int(t[:2]) < 15:  # 夜盤過午夜後 CDate 仍是開盤那天
        sec += 86400
    # 收盤那一刻的成交算在最後一根的最後一秒（不能只減 60 秒：會比前一筆還早而被當成舊資料丟掉）
    return sec - sec % 60 - 1 if clamp_close(sec) != sec else sec


def mis_1m(sid: str, mkt: str) -> list[dict]:
    """行情資訊網的 1 分 K。時間標在結束時間（084600 = 08:45~08:46），要往前移一分鐘。"""
    rd = post("getChartData1M", {"SymbolID": sid})
    d0 = (rd.get("Quote") or {}).get("CDate")
    if not d0:
        return []
    k = contract_month(sid)
    out: dict[int, dict] = {}
    for tm, o, h, l, c, v in rd.get("Ticks") or []:
        hh, mm = int(tm[:2]), int(tm[2:4])
        sec = day_epoch(d0) + hh * 3600 + mm * 60 - 60
        if mkt == "1" and hh < 15:
            sec += 86400
        sec = clamp_close(sec)
        # 收盤會多一列（例 046000 與 050000 都落在 04:59），後一列已包含前一列，直接取代
        out[sec] = {"t": sec, "o": float(o), "h": float(h), "l": float(l), "c": float(c), "v": int(v), "k": k}
    return list(out.values())


def fetch_recent(mkt: str) -> dict[int, tuple]:
    """某盤（日/夜）近月與次月的報價 + 整盤 1 分 K：{rank: (報價或 None, 1 分 K)}。"""
    quotes = quote_list(mkt)
    out = {}
    for rank in MONTHS:
        # 盤前（例如 13:45~15:00 的夜盤）報價已清空，但前一盤的 1 分 K 還查得到，所以不要求有成交價
        q = pick_month(quotes, rank, need_price=False)
        if q:
            out[rank] = ((q if q.get("CLastPrice") else None), mis_1m(q["SymbolID"], mkt), q["SymbolID"])
    return out


async def refresh_recent() -> int:
    """抓最近一個夜盤與日盤的 1 分 K（兩個同時抓），並更新參考價。回傳變動的 K 棒數。"""
    results = await asyncio.gather(*(asyncio.to_thread(fetch_recent, m) for m in ("1", "0")),
                                   return_exceptions=True)
    n = 0
    for mkt, r in zip(("1", "0"), results):  # 先夜盤再日盤
        if isinstance(r, Exception):
            print("行情資訊網 1 分 K 失敗：", err_text(r))
            continue
        for rank, (q, b, sid) in r.items():
            f = feeds[rank]
            n += len(merge(f.bars, b))
            last = max((x["t"] for x in b), default=-1)
            if last >= f.sid_t:  # 合約代碼取最近一盤的
                f.sid_t, f.sid = last, sid
            if q and q.get("CRefPrice"):  # 參考價取最近一盤的
                t = trade_time(q, mkt) or 0
                if t >= f.ref_t:
                    f.ref_t, f.ref = t, float(q["CRefPrice"])
    errs = [r for r in results if isinstance(r, Exception)]
    if len(errs) < len(results):
        state["mis_down_until"] = 0.0
        await set_src("ok")
    else:
        await set_src(None, errs[0])
    return n


# ---------------------------------------------------------------- 日 K（期交所每日交易行情）
def fetch_daily(start: dt.date, end: dt.date) -> dict[int, dict[str, dict]]:
    """期貨每日交易行情（一次最多查一個月）。夜盤（盤後）標在它所屬的交易日。回傳 {rank: {日期: …}}。"""
    body = urllib.parse.urlencode({"down_type": "1", "commodity_id": "TX", "commodity_id2": "",
                                   "queryStartDate": f"{start:%Y/%m/%d}",
                                   "queryEndDate": f"{end:%Y/%m/%d}"}).encode()
    req = urllib.request.Request(DAILY_URL, data=body, headers={
        "Content-Type": "application/x-www-form-urlencoded", **UA})
    with urllib.request.urlopen(req, timeout=15) as r:
        text = r.read().decode("big5", errors="replace")
    if not text.startswith("交易日期"):
        raise RuntimeError("期交所拒絕查詢")
    rows: dict[tuple, dict] = {}  # (日期, 盤別) → {到期月份: K 棒}
    for line in text.splitlines()[1:]:
        f = [x.strip() for x in line.split(",")]
        if len(f) < 18 or f[1] != "TX" or not (f[2].isdigit() and len(f[2]) == 6) or "-" in f[3:7]:
            continue  # 只要月份合約（跳過價差單與沒有成交的）
        sess = {"一般": "day", "盤後": "night"}.get(f[17])
        if not sess:
            continue
        rows.setdefault((f[0].replace("/", "-"), sess), {})[f[2]] = {
            "o": float(f[3]), "h": float(f[4]), "l": float(f[5]), "c": float(f[6]), "v": int(f[9] or 0)}
    out: dict[int, dict[str, dict]] = {m: {} for m in MONTHS}
    for (d, sess), by_month in rows.items():
        months = sorted(by_month)  # 到期月份由近到遠
        for rank in MONTHS:
            if len(months) >= rank:
                out[rank].setdefault(d, {})[sess] = by_month[months[rank - 1]]
    return out


async def load_daily(n_months: int = DAILY_MONTHS):
    """最近幾個日曆月同時抓；有新資料就通知瀏覽器重新載入。"""
    changed = False
    today = tw_now().date()
    ranges, y, m = [], today.year, today.month
    for _ in range(n_months):
        end = min(dt.date(y + m // 12, m % 12 + 1, 1) - dt.timedelta(days=1), today)
        ranges.append((dt.date(y, m, 1), end))
        y, m = (y, m - 1) if m > 1 else (y - 1, 12)
    results = await asyncio.gather(*(asyncio.to_thread(fetch_daily, s, e) for s, e in ranges),
                                   return_exceptions=True)
    for (s, _), r in zip(ranges, results):
        if isinstance(r, Exception):
            print(f"日 K {s:%Y-%m} 失敗：", err_text(r))
        else:
            for rank, d in r.items():
                for day, v in d.items():
                    cur = feeds[rank].daily.setdefault(day, {})
                    if {**cur, **v} != cur:
                        cur.update(v)
                        changed = True
    if changed:
        await broadcast({"reload": True})


# ---------------------------------------------------------------- 逐筆成交下載檔（背景）
def tick_file_bars(date: dt.date) -> dict[int, list[dict]] | None:
    """下載某交易日的逐筆成交檔（含前一晚夜盤 + 當天日盤），組成近月與次月 TX 的 1 分 K：{rank: K 棒}。
    假日或還沒公布回傳 None；被拒絕、連不上等真正的失敗會丟出例外。"""
    req = urllib.request.Request(TICK_ZIP.format(date), headers=UA)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            raw = r.read()
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise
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
        if not (month.isdigit() and len(month) == 6):  # 價差單（202612/202701）等
            continue
        d, tm = f[0].strip(), f[3].strip()
        if d not in base_cache:
            base_cache[d] = day_epoch(d)
        hh, mm = int(tm[:2]), int(tm[2:4])
        sec = base_cache[d] + hh * 3600 + mm * 60
        sess = "day" if DAY_S <= hh * 60 + mm <= DAY_E else "night"
        sessions[sess].append((month, sec - sec % 60, float(f[4]), int(f[5])))

    result: dict[int, list[dict]] = {}
    for rank in MONTHS:
        out: dict[int, dict] = {}
        for trades in sessions.values():
            months = sorted({m for m, *_ in trades})  # 該盤的月份合約，由近到遠
            if len(months) < rank:
                continue
            want = months[rank - 1]
            for m, t, p, q in trades:  # 檔案依時間排序
                if m != want:
                    continue
                t = clamp_close(t)
                b = out.get(t)
                if b:
                    b["h"], b["l"], b["c"] = max(b["h"], p), min(b["l"], p), p
                    b["v"] += q
                else:
                    out[t] = {"t": t, "o": p, "h": p, "l": p, "c": p, "v": q, "k": want}
        for b in out.values():
            b["v"] = round(b["v"] / 2)  # 檔案的成交量是買賣雙邊合計
        result[rank] = list(out.values())
    return result


async def backfill_history():
    """背景補更早的 1 分 K；補完通知瀏覽器重新載入。"""
    today = tw_now().date()
    weekdays = [today - dt.timedelta(days=i) for i in range(HIST_LOOKBACK + 1)]
    weekdays = [d for d in weekdays if d.weekday() < 5][:HIST_DAYS + 3]  # 多留幾天給假日
    todo = [d for d in weekdays if d.isoformat() not in done_days]
    if not todo:
        return
    print(f"背景下載 {len(todo)} 個交易日的逐筆成交檔…")
    sem = asyncio.Semaphore(HIST_WORKERS)

    async def one(d):
        async with sem:
            try:
                return d, await asyncio.to_thread(tick_file_bars, d)
            except Exception as e:
                return d, e

    async def batch(days):
        got, failed = 0, []
        for d, r in await asyncio.gather(*(one(d) for d in days)):
            if isinstance(r, Exception):
                failed.append((d, r))
            elif r:
                done_days.add(d.isoformat())
                for rank, b in r.items():  # 行情資訊網的資料較新，不覆蓋
                    got += len(merge(feeds[rank].bars, b, overwrite=False))
        if failed:
            print(f"逐筆成交檔有 {len(failed)} 天下載失敗（{failed[0][0]} 起）：{err_text(failed[0][1])}")
        save()  # 幾十毫秒；在主迴圈做，避免和即時更新同時改 bars
        if got:
            await broadcast({"reload": True})
        return got

    # 最新的一天先抓（盤前行情網查不到上一個夜盤，要靠它），讓畫面先更新；再補其餘的
    got = await batch(todo[:1]) + await batch(todo[1:])
    print(f"背景下載結束，新增 {got} 根 1 分 K（近月 {len(feeds[1].bars)} 根、次月 {len(feeds[2].bars)} 根）")


# ---------------------------------------------------------------- 即時
def apply_tick(bars: list[dict], t: int, p: float, v: int, k: str | None):
    mt = t - t % 60
    last = bars[-1] if bars else None
    if last and last["t"] == mt:
        last["h"], last["l"], last["c"] = max(last["h"], p), min(last["l"], p), p
        last["v"] += v
    elif not last or mt > last["t"]:
        bars.append({"t": mt, "o": p, "h": p, "l": p, "c": p, "v": v, "k": k})


def find_rolls():
    """從近月 1 分 K 的合約標記找出換月點：合約變了，就取換月前最後一個「近月是舊合約、次月是新合約」的
    同一分鐘，新 − 舊 收盤價就是價差。結果併進 rolls（會存檔，K 棒過期刪掉後還留著）。"""
    near, nxt = feeds[1].bars, {b["t"]: b for b in feeds[2].bars}
    prev = None
    for i, b in enumerate(near):
        k = b.get("k")
        if not k:
            continue
        if prev and k > prev and k not in rolls:
            for x in reversed(near[:i]):
                if b["t"] - x["t"] > 5 * 86400:  # 往前最多找 5 天
                    break
                y = nxt.get(x["t"])
                if x.get("k") == prev and y and y.get("k") == k:
                    rolls[k] = {"t": b["t"], "from": prev, "gap": round(y["c"] - x["c"], 1)}
                    print(f"偵測到換月 {prev} → {k}，價差 {rolls[k]['gap']:+.0f}")
                    break
        prev = k


async def broadcast(msg: dict):
    text = json.dumps(msg)
    for ws in list(clients):
        try:
            await ws.send_text(text)
        except Exception:
            clients.discard(ws)


async def handle(f: Feed, quotes: list[dict], mkt: str):
    q = pick_month(quotes, f.rank)
    if not q:
        return
    t = trade_time(q, mkt)
    if t is None or t < f.last_t:
        return
    p, vol = float(q["CLastPrice"]), int(q.get("CTotalVolume") or 0)
    key = (q["SymbolID"], mkt, q["CDate"])
    # 首頁備援算出的參考價和主要來源的基準不一定相同：只在還沒有參考價、或換到新的一盤時才用，避免兩邊交替時來回跳
    use_ref = not q.get("fallback") or f.ref is None or key != f.key
    if use_ref and q.get("CRefPrice") and float(q["CRefPrice"]) != f.ref:
        f.ref, f.ref_t = float(q["CRefPrice"]), t
        await broadcast({"m": f.rank, "ref": f.ref})
    if key != f.key:  # 新的盤或換月：以目前累計量當基準，不把整盤的量灌進一根
        print(f"追蹤{'近月' if f.rank == 1 else '次月'} {q['SymbolID']}（{'日盤' if mkt == '0' else '夜盤'} {q['CDate']}）")
        f.key, f.vol, f.sid, f.sid_t = key, vol, q["SymbolID"], t
        f.bid = f.ask = f.px = None
        f.flow.clear()
    dv = max(vol - f.vol, 0)
    f.vol = vol
    # 首頁備援沒有成交時間（用現在時間代替）：量沒增加或不在盤中就不是新成交，不能產生 K 棒（例如國定假日）
    if q.get("fallback") and (not dv or not in_session(t)):
        return
    # 買賣方向（推估）：成交價碰到上一刻的賣價＝主動買、碰到買價＝主動賣；介於中間就看價格往上或往下
    side, bid, ask, px = 0, f.bid, f.ask, f.px
    if ask and p >= ask:
        side = 1
    elif bid and p <= bid:
        side = -1
    elif px:
        side = (p > px) - (p < px)
    f.bid, f.ask, f.px = (float(q.get("CBestBidPrice") or 0) or None,
                          float(q.get("CBestAskPrice") or 0) or None, p)
    if dv == 0 and t == f.last_t:
        return  # 沒有新成交
    f.last_t = t
    apply_tick(f.bars, t, p, dv, contract_month(q["SymbolID"]))
    if dv:
        f.flow.append({"t": t, "p": p, "v": dv, "s": side})
    await broadcast({"m": f.rank, "t": t, "p": p, "v": dv, "s": side})


async def correct_bars(f: Feed):
    """用行情資訊網 1 分 K 校正已收完的 K 棒（2 秒取樣會漏掉中間的高低點）。"""
    if not f.key:
        return
    sid, mkt, _ = f.key
    live_min = f.last_t - f.last_t % 60
    end = live_min + 60 if session_over(mkt) else live_min  # 收盤後連最後一根也校正
    fixed = [b for b in await asyncio.to_thread(mis_1m, sid, mkt) if b["t"] < end]
    changed = merge(f.bars, fixed)
    if changed:
        await broadcast({"m": f.rank, "fix": changed})


def load():
    """存檔格式：{"1": 近月 1 分 K, "2": 次月 1 分 K, "done": 已下載的交易日}；舊版只有近月的 list 也讀得懂。"""
    if not DATA_FILE.exists():
        return
    try:
        d = json.loads(DATA_FILE.read_text(encoding="utf-8"))
    except Exception as e:
        print("讀取存檔失敗：", e)
        return
    if isinstance(d, list):
        d = {"1": d}
    for m in MONTHS:
        feeds[m].bars[:] = sorted(d.get(str(m)) or [], key=lambda b: b["t"])
    done_days.update(d.get("done") or [])
    rolls.update(d.get("rolls") or {})
    print(f"載入存檔：近月 {len(feeds[1].bars)} 根、次月 {len(feeds[2].bars)} 根 1 分 K")


def save():
    find_rolls()
    for f in feeds.values():
        if f.bars:
            cutoff = f.bars[-1]["t"] - KEEP_DAYS * 86400
            f.bars[:] = [b for b in f.bars if b["t"] >= cutoff]
    oldest = (tw_now().date() - dt.timedelta(days=KEEP_DAYS)).isoformat()
    done_days.difference_update({d for d in done_days if d < oldest})
    tmp = DATA_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps({**{str(m): f.bars for m, f in feeds.items()}, "done": sorted(done_days),
                               "rolls": rolls}), encoding="utf-8")
    tmp.replace(DATA_FILE)


async def poll_once():
    mkt = market_to_poll()
    if mkt:
        quotes = None
        if time.time() >= state["mis_down_until"]:
            try:
                quotes = await asyncio.to_thread(quote_list, mkt)  # 一次就有所有月份
                if state["mis_down_until"]:
                    print("行情資訊網恢復，改回主要來源")
                    state["mis_down_until"] = 0.0
                await set_src("ok")
            except Exception as e:
                if not state["mis_down_until"]:
                    print(f"行情資訊網連不上（{err_text(e)}），改用期交所首頁行情（只有近月），每 {MIS_RETRY_SEC} 秒試一次主要來源")
                state["mis_down_until"] = time.time() + MIS_RETRY_SEC
        if quotes is None:
            quotes = await asyncio.to_thread(www_quote_list, mkt)
            await set_src("backup")
        for f in feeds.values():
            await handle(f, quotes, mkt)
    return mkt


async def poller():
    loop = asyncio.get_running_loop()
    delay, last_save, last_fix = POLL_SEC, loop.time(), loop.time()
    while True:
        try:
            if await poll_once() is None:
                if last_save is not None:  # 剛休市：把最後的資料存檔一次
                    save()
                    last_save = None
                await asyncio.sleep(30)
                continue
            if loop.time() - last_fix > 60 and not state["mis_down_until"]:
                last_fix = loop.time()
                try:
                    for f in feeds.values():
                        await correct_bars(f)
                except Exception as e:  # 校正失敗不影響即時更新
                    print("校正 1 分 K 失敗：", e)
            delay = POLL_SEC
        except Exception as e:
            delay = min(delay * 2, 60)  # 出錯就放慢，避免狂打期交所
            print(f"抓取失敗（{delay:.0f} 秒後重試）：{err_text(e)}")
            await set_src(None, e)
        if last_save is None or loop.time() - last_save > 60:
            save()  # 幾十毫秒；在主迴圈做，避免和即時更新同時改 bars
            last_save = loop.time()
        await asyncio.sleep(delay)


def missing_latest() -> bool:
    """最近一個應該已經公布的交易日（平日 15:30 後），日 K 或逐筆檔是不是還沒有。"""
    now = tw_now()
    d = now.date()
    if now.hour * 60 + now.minute < PUBLISH_MIN:
        d -= dt.timedelta(days=1)
    while d.weekday() >= 5:
        d -= dt.timedelta(days=1)
    day = d.isoformat()
    return day not in done_days or "day" not in feeds[1].daily.get(day, {})


async def maintain():
    """長時間開著時的維護：睡眠醒來補資料、來源中斷時在休市期間重試、每天補日 K 與逐筆檔。"""
    last = tried = retried = time.time()
    while True:
        await asyncio.sleep(60)
        now = time.time()
        try:
            slept = now - last > 180  # 本來 60 秒一輪，隔太久代表電腦睡眠過
            if slept:
                print(f"偵測到暫停了 {(now - last) / 60:.0f} 分鐘，補抓資料")
                tried = 0
            if slept or (state["src"] == "down" and market_to_poll() is None and now - retried >= 300):
                retried = now
                if await refresh_recent():
                    await broadcast({"reload": True})
            if now - tried >= CATCH_UP_SEC and missing_latest():
                tried = now
                await load_daily(2)
                await backfill_history()
        except Exception as e:
            print("維護工作失敗：", err_text(e))
        last = time.time()


async def reload_when_done(tasks):
    """啟動時逾時的下載在背景抓完後，通知瀏覽器重新載入。"""
    await asyncio.gather(*tasks, return_exceptions=True)
    await broadcast({"reload": True})


@asynccontextmanager
async def lifespan(app: FastAPI):
    t0 = time.time()
    load()
    late = []
    startup = [asyncio.create_task(refresh_recent()), asyncio.create_task(load_daily())]
    try:  # 最近一盤的 1 分 K 與日 K 同時抓，最多等 STARTUP_TIMEOUT 秒；逾時就讓它們在背景抓完，不中斷
        await asyncio.wait_for(asyncio.shield(asyncio.gather(*startup)), STARTUP_TIMEOUT)
    except asyncio.TimeoutError:
        print(f"期交所回應較慢，先開站（{STARTUP_TIMEOUT} 秒）")
        late.append(asyncio.create_task(reload_when_done(startup)))
    find_rolls()
    print(f"啟動完成 {time.time() - t0:.1f} 秒：" + "、".join(
        f"{'近月' if m == 1 else '次月'} {f.sid} {len(f.bars)} 根 1 分 K／{len(f.daily)} 根日 K" for m, f in feeds.items()))
    tasks = [asyncio.create_task(poller()), asyncio.create_task(backfill_history()),
             asyncio.create_task(maintain()), *late]
    yield
    for t in tasks:
        t.cancel()
    save()


app = FastAPI(lifespan=lifespan)
app.add_middleware(GZipMiddleware, minimum_size=1000, compresslevel=5)  # K 線 JSON 約可壓到 1/6


def feed(m: int) -> Feed:
    return feeds.get(m) or feeds[1]


@app.get("/")
def index():
    return FileResponse(HERE / "index.html")


@app.get("/api/kbars")
def kbars(days: int = 3, m: int = 1):  # days 只為與 server.py 相容；回傳存檔內全部
    return JSONResponse(feed(m).bars, headers={"X-Source": "taifex"})


def spread() -> float | None:
    """次月 − 近月 價差：取兩個月份都有的最近一分鐘收盤價相減（畫線在次月時要加上這個點數）。"""
    near = {b["t"]: b["c"] for b in feeds[1].bars[-600:]}
    for b in reversed(feeds[2].bars[-600:]):
        if b["t"] in near:
            return round(b["c"] - near[b["t"]], 1)
    return None


@app.get("/api/quote")
def quote(m: int = 1):
    f = feed(m)
    return {"ref": f.ref, "now": exch_now(), "poll": POLL_SEC, "contract": contract_month(f.sid),
            "spread": spread(), "near": contract_month(feeds[1].sid),
            "src": state["src"], "err": state["err"],
            "rolls": sorted(({"to": k, **v} for k, v in rolls.items()), key=lambda r: r["t"])}


@app.get("/api/flow")
def flow_list(m: int = 1):
    """本盤每次取樣的成交量與推估方向（大單面板用；伺服器重開後從頭累積）。"""
    return feed(m).flow


@app.get("/api/daily")
def daily_bars(m: int = 1):
    """最近 DAILY_COUNT 個已收完日盤的交易日（今天的日 K 由前端用 1 分 K 自己組）。"""
    rows = [{"d": d, "t": day_epoch(d.replace("-", "")), **v}
            for d, v in sorted(feed(m).daily.items()) if "day" in v]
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
            print("立即更新失敗：", err_text(e))
            await set_src(None, e)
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
