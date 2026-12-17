# GFW Hourly Tracks freshness investigation — 2026-09-18

Read-only live checks around 12:32–12:40 Asia/Taipei. No collector run, external write, deployment, schedule change, or repair performed.

## Findings

- Official authenticated `GET https://gateway.api.globalfishingwatch.org/v3/datasets/public-global-presence:latest` returned HTTP 200, id `public-global-presence:v4.0`, status `done`, endDate `2026-09-14T00:00:00.000Z`. This proves source metadata extends beyond August 21; it does not certify every cell/hour is populated or finalized.
- `live.gfw_hourly_publish_runs` latest successful row: release `2026-08-21`, schema 3, published `2026-08-26T07:14:55.875894Z`, is_current true, root `deploy-assets/global-maritime/gfw-hourly/v3-shadow/manifest.json`.
- Since August 27: 20 failed rows with `RuntimeError: tippecanoe and pmtiles executables are required for browser assets`; two other failures September 1/5 were GFW HTTP read timeouts. September 2 has an old `running` row, which does not establish a currently active job.
- September 18 run started 00:30 UTC, targeted September 13, failed 00:41:56 UTC with the missing-executables error. Latest 12 daily runs share that error.
- Code root cause: `scripts/gfw_hourly_browser_assets.py` fixes both binaries under `/opt/homebrew/bin`; Dockerfile uses Linux `python:3.11-slim` and installs neither tool. `_pmtiles` rejects missing paths. The publisher reaches asset building after fetching AIS/SAR reports.
- S3 v3 root LastModified August 26 07:14:53 UTC. Production HTTP `https://mini-taiwan-pulse.itsmigu.com/global-maritime/gfw-hourly/v3-shadow/manifest.json` returned 200 with August 15–21 data. This is stale published data, not merely a browser-cache issue.
- S3 v4 root was NoSuchKey; production `/global-maritime/gfw-hourly/v4/manifest.json` returned 404. Frontend `docs/features/global-maritime/handoff.md` records v4 as local-only with external release/activation not completed. Repairing v3 does not establish v4 production readiness.

## Wider collector check

- Production `/health`: healthy, main loop heartbeat age 0.2 seconds, DB connected, breaker closed, zero connect failures.
- Read-only `public.health_snapshot` over the checked-in table manifest showed fresh September 18 writes for YouBike, bus, intercity bus, trains, ships/AISStream positions, flights, weather, AQ, rain, water levels, power, news and other core tables. This is a snapshot, not proof every collector has been continuously successful.
- Additional follow-ups: AISStream archive monitor queries nonexistent `created_at`; fare_offers latest observed_at September 8 (configured 48-hour expectation, actual scheduler state not checked). AISStream started_at September 16 alone is not evidence of failure because position/health rows remain fresh.
- Event-driven/deduplicated tables and intentionally disabled old GFW presence tables must not be classified as failed solely from old/empty observation timestamps.

## Monitoring gap and recommended repair

`config/realtime_tables.yaml` monitors GFW `started_at`, not successful publication. A failed daily run can therefore look fresh. Monitor latest successful publication, current manifest data date, failed runs, and orphaned running receipts separately.

For v3 recovery: use portable configurable/PATH binary resolution, install pinned Linux binaries in the image, fail fast before report downloads, test image tool availability and asset production, then deploy/rerun only under release authorization. Independently decide whether to complete the existing v4 external release; do not silently combine that with v3 repair.
