# GIS Data Collectors

**讓 Mini Taiwan Pulse 日夜保持更新的程式。**

超過 100 支收集程式會定時抓取公開資料，整理後存起來，讓地圖可以顯示和重播。內容涵蓋交通、天氣、地震、河川、空氣品質、船舶、衛星等，以台灣為主。

[English](README.md) · **繁體中文** · [回報問題](https://github.com/ianlkl11234s/gis-data-collectors/issues)

### [▶ 在地圖上看這些資料](https://mini-taiwan-pulse.itsmigu.com/)

## 為什麼要做

很多公開資料只告訴你**現在**的狀況，一小時後就查不到了。這些程式把資料存下來，我們才能重播颱風經過、比較這個月和上個月，或找出規律。

```mermaid
flowchart LR
  A[公開資料服務] --> B[收集程式]
  B --> C[(資料庫<br>供即時地圖使用)]
  B --> D[(封存檔<br>保留歷史)]
  C --> E[Mini Taiwan Pulse<br>和其他地圖]
  D --> E
```

## 收集哪些資料

| 主題 | 例子 | 主要來源 |
|---|---|---|
| 交通 | 公車、鐵路、國道、停車、公共自行車 | TDX、高速公路局 |
| 船舶、飛機和太空 | 船舶和飛機位置、衛星、火箭發射 | 航港局、OpenSky Network、Space-Track |
| 天氣和海洋 | 雷達、衛星雲圖、颱風、落雷、潮位 | 中央氣象署、日本氣象廳、NOAA |
| 地震和災害 | 各鄉鎮震度、官方警報、道路封閉 | 中央氣象署、NCDR、USGS |
| 水 | 水庫、河川、雨量、地下水、道路淹水 | 水利署、各縣市政府 |
| 環境 | 空氣品質、紫外線、輻射、工廠排放 | 環境部、核能安全委員會 |
| 日常生活 | 急診、供電、食品價格、圖書館座位 | 衛生福利部、台電、農業部 |
| 新聞和網路 | 新聞事件、網路中斷 | 新聞來源、GDELT、Cloudflare Radar、IODA |

每支程式多久執行一次、寫到哪裡，請看[完整清單](docs/handbook/collectors.md)。

## 怎麼維持穩定

- **程式不會互相卡住。** 每支各自執行；如果還沒跑完，就跳過下一次。
- **資料庫中斷也不會掉資料。** 紀錄會先留在磁碟，之後再補送。
- **保留歷史。** 每天的檔案都會打包封存。
- **抓得到無聲的失敗。** 每日報告會互相比對收集程式、資料庫和封存檔。

我們也把踩過的雷寫下來。[手冊](docs/handbook/README.md)記錄了設計原則、各來源的限制和過去的錯誤。如果你也在收集台灣的開放資料，也許用得上。

## 在自己的電腦執行

這個專案是為我們自己的主機設計的，請把它當成參考，而不是現成的工具。你需要 Python 3，以及各服務的免費金鑰，例如 [TDX](https://tdx.transportdata.tw/) 和[中央氣象署](https://opendata.cwa.gov.tw/)。

```bash
git clone --depth 1 https://github.com/ianlkl11234s/gis-data-collectors.git
cd gis-data-collectors
pip3 install -r requirements.txt
cp .env.example .env
python3 main.py
```

啟動前，請先把金鑰填進 `.env`，你也可以在裡面開關每支程式。沒有資料庫時，結果會存成你電腦上的檔案。

部署、監控和資料夾結構，請看[維護手冊](docs/MAINTAINING.md)。

## 使用資料前請先知道

這個 repo 只有程式碼，沒有資料。各來源有自己的使用規定和次數限制，收集前請先閱讀。其中很多是公共服務，請不要抓得太頻繁。

## 授權

這個 repo 目前還沒有授權條款。你可以閱讀程式碼；如果想拿去使用，請[先詢問](https://github.com/ianlkl11234s/gis-data-collectors/issues)。

---

Migu 的個人專案。歡迎到 [Threads](https://www.threads.com/@ianlkl1314) 打招呼。
