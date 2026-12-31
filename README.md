# GIS Data Collectors

**The programs that keep Mini Taiwan Pulse up to date, day and night.**

More than 100 collectors fetch public data on a schedule, clean it, and store it so that it can be mapped and replayed. They cover traffic, weather, earthquakes, rivers, air quality, ships, satellites and more, mostly for Taiwan.

**English** · [繁體中文](README.zh-TW.md) · [Report a problem](https://github.com/ianlkl11234s/gis-data-collectors/issues)

### [▶ See the data on the map](https://mini-taiwan-pulse.itsmigu.com/?lang=en)

## Why it exists

Many public data services only tell you what is happening **now**. An hour later, that information is gone. These collectors save it, so we can replay a typhoon, compare this month with last, or look for patterns.

```mermaid
flowchart LR
  A[Public data services] --> B[Collectors]
  B --> C[(Database<br>for live maps)]
  B --> D[(Archive<br>for history)]
  C --> E[Mini Taiwan Pulse<br>and other maps]
  D --> E
```

## What we collect

| Topic | Examples | Main sources |
|---|---|---|
| Transport | Buses, trains, freeways, parking, bike share | TDX, Freeway Bureau |
| Ships, planes and space | Vessel and aircraft positions, satellites, rocket launches | Maritime and Port Bureau, OpenSky Network, Space-Track |
| Weather and ocean | Radar, satellite images, typhoons, lightning, tides | Central Weather Administration, Japan Meteorological Agency, NOAA |
| Earthquakes and hazards | Shaking by township, official alerts, road closures | Central Weather Administration, NCDR, USGS |
| Water | Reservoirs, rivers, rainfall, groundwater, street flooding | Water Resources Agency, city governments |
| Environment | Air quality, UV, radiation, factory emissions | Ministry of Environment, Nuclear Safety Commission |
| Daily life | Emergency rooms, power supply, food prices, library seats | Ministry of Health and Welfare, Taipower, Ministry of Agriculture |
| News and internet | News events, internet outages | News feeds, GDELT, Cloudflare Radar, IODA |

For every collector, how often it runs and where it writes, see the [full list](docs/handbook/collectors.md) (in Chinese).

## How we keep it reliable

- **Collectors don't block each other.** Each one runs on its own. If it is still busy, the next run is skipped.
- **Data survives a database outage.** Records wait on disk and are sent again later.
- **History is kept.** Each day's files are packed and archived.
- **Silent failures are caught.** A daily report compares the collectors, the database and the archive.

We also write down what went wrong. The [handbook](docs/handbook/README.md) (in Chinese) covers design rules, the limits of each source and past mistakes. It may help if you collect Taiwan's open data yourself.

## Run it on your computer

This project is built for our own servers, so treat it as a reference rather than a ready-made tool. You need Python 3 and free keys from the services you want, such as [TDX](https://tdx.transportdata.tw/) and the [Central Weather Administration](https://opendata.cwa.gov.tw/).

```bash
git clone --depth 1 https://github.com/ianlkl11234s/gis-data-collectors.git
cd gis-data-collectors
pip3 install -r requirements.txt
cp .env.example .env
python3 main.py
```

Before you start it, put your keys in `.env`. That file also lets you turn each collector on or off. Without a database, results are saved as files on your computer.

For deployment, monitoring and folder structure, see the [maintainer guide](docs/MAINTAINING.md) (in Chinese).

## Before you use the data

This repository holds code, not data. Each source sets its own terms and request limits, so read them before you collect. Please keep request rates low, because many of these are public services.

## License

This repository doesn't have a license yet. You can read the code, but please [ask first](https://github.com/ianlkl11234s/gis-data-collectors/issues) if you want to reuse it.

---

A personal project by Migu. Say hello on [Threads](https://www.threads.com/@ianlkl1314).
