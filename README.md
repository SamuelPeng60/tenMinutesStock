# 台指期看盤（tenMinutesStock）

台指期（TXF 近月／次月）K 線看盤網頁：一個 `index.html` 前端，搭配兩種後端擇一使用。

- 月份：近月、次月（依到期月份排序，結算後自動換到下一個月）
- 週期：1 分 K、2 分 K、10 分 K、60 分 K、日 K
- 盤別：日盤、夜盤、日夜盤
- 指標：MA5、MA10、MA20、布林通道 (20,2)
- 畫線：斜線、水平線、垂直線（可拖曳、刪除，存在瀏覽器）
- 即時更新、立即更新按鈕、期交所時間時鐘、漲跌以參考價（前一日結算價）計算

## 兩種後端

| | 免 API 版 `server_taifex.py` | Shioaji 版 `server.py` |
|---|---|---|
| 需要 | 不需要帳號 | 永豐帳號與 API key |
| 即時 | 每 2 秒抓一次期交所行情網 | 逐筆 tick |
| 歷史 | 分 K 約 10 個交易日、日 K 50 根 | Shioaji 歷史 K 線 |

## 執行

```bash
pip install fastapi "uvicorn[standard]"

# 免 API 版
uvicorn server_taifex:app --host 0.0.0.0 --port 8000

# 或 Shioaji 版（另需 pip install shioaji）
export SJ_API_KEY=...  SJ_SECRET_KEY=...
uvicorn server:app --host 0.0.0.0 --port 8000
```

瀏覽器開 <http://localhost:8000/>。沒有連上後端時，頁面會改用隨機產生的模擬資料。

## 免 API 版的資料來源（期交所公開資料）

1. 最近一個日盤與夜盤：期交所行情資訊網的 1 分 K
2. 日 K：期交所期貨每日交易行情
3. 更早的分 K：期交所前 30 個交易日期貨每筆成交資料（背景下載，存在 `taifex_1m.json`）
4. 即時：每 2 秒抓一次行情資訊網報價，每分鐘用 1 分 K 校正已收完的 K 棒

第一次啟動約 1 秒就能看圖，更早的歷史會在背景補齊後自動更新畫面。

注意：行情資訊網不是正式公開的 API，期交所改版就可能失效。資料僅供參考，不構成投資建議。
