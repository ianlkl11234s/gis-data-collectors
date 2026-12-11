"""
每日報告任務

每天早上發「一則」Telegram 日報（手機一屏）：整體結論、現在還壞的、昨天壞過已恢復、
資料停更前 5、例行任務、昨天的小錯誤數。全綠時 3 行內。
舊的長版日報（81 支 collector 逐一列、127 張表新鮮度、S3、成本…）不再送 Telegram，
改寫到 S3 `_daily_report/<YYYY-MM-DD>.md`。送出後 ping HC_DAILY_REPORT_PING_URL（死人開關）。
分級規則見 utils/alerting.py 與 docs/handbook/operations.md §1。
"""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import shutil

import config
from utils.notify import send_telegram

# 與 collectors/base.py 保持一致的 Taipei 時區
# 避免和 tz-aware 的 last_run 比較時爆出 offset-naive/aware 錯誤
TAIPEI_TZ = timezone(timedelta(hours=8))
DISK_WARN_PERCENT = 80
DISK_CRITICAL_PERCENT = 90


def _expected_archive_date(cfg: dict, today: datetime) -> str:
    """根據 cfg.s3_prefixes 的 archive_lag_days 算出『今天應有的最新 archive 日期』。

    用於修正 HiCloud VM 那種「保留 N 天本地、第 N+1 天才上 S3」的延遲歸檔 collector，
    避免被誤判為 stale。沒設 archive_lag_days → 預設 1（昨天就該有）。
    """
    lag = 1
    for p in cfg.get("s3_prefixes", []):
        if not p.get("expected_daily"):
            continue
        lag = max(lag, p.get("archive_lag_days", 1))
    return (today - timedelta(days=lag)).strftime("%Y-%m-%d")


class DailyReportTask:
    """每日報告任務"""

    def __init__(self, collectors: list, archive_task=None):
        """
        Args:
            collectors: 所有啟用的收集器實例
            archive_task: 歸檔任務實例（可選）
        """
        self.collectors = collectors
        self.archive_task = archive_task
        self.last_archive_result = None  # 由外部設定最近一次歸檔結果
        self._start_time = datetime.now()

    def run(self):
        """產生並發送每日日報（一則），長版寫到 S3。"""
        print(f"\n{'=' * 60}")
        print(f"📊 產生每日報告 ({datetime.now().strftime('%Y-%m-%d %H:%M:%S')})")
        print(f"   collectors: {len(self.collectors)} 個")
        print(f"{'=' * 60}")

        detail_key = None
        try:
            detail_key = self._upload_full_report()
        except Exception as e:
            print(f"⚠️ 長版日報寫 S3 失敗（不影響 Telegram 日報）: {e}")

        try:
            message = self._build_compact_report(detail_key=detail_key)
        except Exception as e:
            import traceback
            tb = traceback.format_exc()
            print(f"❌ 日報產生失敗: {e}\n{tb}")
            message = (f"⚠️ Pulse 日報產生失敗{self._tag()}\n"
                       f"{type(e).__name__}: {str(e)[:300]}\n請看 collector log。")

        ok = send_telegram(message, parse_mode=None, slack_channel='daily')
        print("✓ 每日日報已發送" if ok else "❌ 每日日報發送失敗")
        if ok:
            self._ping_healthcheck()

    @staticmethod
    def _tag() -> str:
        return f" [{config.INSTANCE_NAME}]" if config.INSTANCE_NAME else ""

    def _ping_healthcheck(self) -> None:
        url = getattr(config, "HC_DAILY_REPORT_PING_URL", "")
        if not url:
            return
        try:
            import requests
            requests.get(url, timeout=10)
        except Exception as e:  # ping 失敗不影響日報
            print(f"⚠️ HC ping 失敗: {type(e).__name__}")

    def _upload_full_report(self) -> str | None:
        """舊長版日報寫到 S3 _daily_report/<date>.md；回傳 key（S3 未設定回 None）。"""
        if not config.S3_BUCKET:
            return None
        report = self._build_report()
        key = f"_daily_report/{datetime.now(TAIPEI_TZ):%Y-%m-%d}.md"
        from storage.s3 import S3Storage
        s3 = S3Storage()
        s3.s3.put_object(Bucket=s3.bucket, Key=key, Body=report.encode("utf-8"),
                         ContentType="text/markdown; charset=utf-8")
        print(f"✓ 長版日報已寫入 s3://{s3.bucket}/{key}")
        return key

    def _build_report(self) -> str:
        """組裝報告訊息（每個區塊獨立 try/except，避免一個掛全掛）"""
        yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
        tag = f" [{config.INSTANCE_NAME}]" if config.INSTANCE_NAME else ""
        lines = [f"📊 *資料收集日報{tag} — {yesterday}*\n"]

        # 開頭健診摘要：讀者一眼判斷昨日狀態
        try:
            lines.append(self._section_health_summary())
        except Exception as e:
            print(f"⚠️ 日報區塊 [昨日健診] 失敗: {e}")
            lines.append(f"\n⚠️ *昨日健診*\n  產生失敗: {e}")

        sections = [
            ("收集狀態", self._section_collector_status),
            ("Supabase realtime 寫入", self._section_supabase_realtime),
            ("GFW 發布健康", self._section_gfw_hourly_publish),
            ("S3 archives 心跳", self._section_s3_archives),
            ("Supabase 備份健康", self._section_backup_health),
            ("Retention 覆蓋", self._section_retention_coverage),
            ("跨層一致性", self._section_cross_layer),
            ("HiCloud VM 健康", self._section_external_vm_health),
            ("異常 7 天趨勢", self._section_anomaly_trend),
            ("檔案統計", self._section_file_stats),
            ("S3 統計", self._section_s3_stats),
            ("成本趨勢", self._section_cost_trend),
            ("今日 Action", self._section_today_action),
        ]

        # 歸檔結果（有設定才加）
        if self.archive_task:
            sections.append(("歸檔結果", self._section_archive))

        sections.append(("系統資訊", self._section_system_info))

        for name, fn in sections:
            try:
                lines.append(fn())
            except Exception as e:
                print(f"⚠️ 日報區塊 [{name}] 失敗: {e}")
                lines.append(f"\n⚠️ *{name}*\n  產生失敗: {e}")

        return '\n'.join(lines)

    def _section_health_summary(self) -> str:
        """整份日報跑完前先給結論：昨日是『正常 / 有問題 / 嚴重』。

        判定規則：
          🔴 嚴重 — critical 表 DEAD/STALE/NEVER，或 critical S3 落後 >=3 天，或 VM 失聯
          🟡 有問題 — 任何非 critical 異常、ERR、跨層斷層、collector 有錯誤
          🟢 正常 — 全綠
        """
        from tasks import monitoring

        sb_dead = sb_stale = sb_never = sb_err = 0
        sb_critical_bad = False
        try:
            rt_tables = self._freshness_checked(monitoring.load_realtime_tables())
            rt_meta = {(t["schema"], t["table"]): t for t in rt_tables}
            for r in monitoring.query_realtime_health(rt_tables) if rt_tables else []:
                t = rt_meta.get((r["schema"], r["table"]), {})
                if r.get("error"):
                    sb_err += 1
                    continue
                status, _ = monitoring.classify_freshness(
                    r["max_time"], t.get("expected_interval_min", 60)
                )
                if status == "DEAD":
                    sb_dead += 1
                    # 只有 critical 表 DEAD（>12x interval）才算「嚴重」
                    # STALE/NEVER 不觸發 🔴，避免重啟期暫時舊資料造成假嚴重
                    if t.get("critical"):
                        sb_critical_bad = True
                elif status == "STALE":
                    sb_stale += 1
                elif status == "NEVER":
                    sb_never += 1
        except Exception as e:
            return f"\n🩺 *昨日健診*\n  摘要產生失敗: {e}"

        s3_stale = 0
        s3_critical_severe = False
        try:
            cmap = monitoring.load_cross_layer_map()
            s3_dates = monitoring.list_archive_dates_per_collector()
            now_tw_h = datetime.now(TAIPEI_TZ)
            for name, cfg in cmap.items():
                if not cfg.get("enabled"):
                    continue
                for sp in cfg.get("s3_prefixes", []):
                    if not sp.get("expected_daily"):
                        continue
                    last = s3_dates.get(name)
                    expected = _expected_archive_date(cfg, now_tw_h)
                    if last is None or last < expected:
                        s3_stale += 1
                        if last and cfg.get("critical"):
                            days = (
                                datetime.strptime(expected, "%Y-%m-%d")
                                - datetime.strptime(last, "%Y-%m-%d")
                            ).days
                            if days >= 3:
                                s3_critical_severe = True
                    break
        except Exception:
            pass

        vm_lost = 0
        try:
            for entry in monitoring.list_vm_health_snapshots(max_age_hours=26):
                if entry["is_lost"] or entry["snapshot"] is None:
                    vm_lost += 1
        except Exception:
            pass

        errors_y = self._errors_yesterday()
        collector_err = sum(1 for c in self.collectors if errors_y.get(c.name, 0) > 0)
        disk_severity, disk_message = self._filesystem_pressure_state()

        cross_break = 0
        try:
            cmap2 = monitoring.load_cross_layer_map()
            rt_tables2 = monitoring.load_realtime_tables()
            rt_results2 = monitoring.query_realtime_health(rt_tables2) if rt_tables2 else []
            rt_24h_count = {(r["schema"], r["table"]): r.get("count_24h", 0) for r in rt_results2}
            rt_max_time2 = {(r["schema"], r["table"]): r.get("max_time") for r in rt_results2}
            event_keys2 = _event_driven_keys(rt_tables2)
            s3_dates2 = monitoring.list_archive_dates_per_collector()
            now_tw_c = datetime.now(TAIPEI_TZ)
            for name, cfg in cmap2.items():
                if not cfg.get("enabled"):
                    continue
                sb_tables = [t for t in cfg.get("supabase_tables") or []
                             if tuple(t.split(".", 1)) not in event_keys2]
                if sb_tables:
                    interval = cfg.get("expected_interval_min", 60)
                    if interval >= 720:
                        threshold_min = max(interval * 3, 1440)
                        b_ok = False
                        for t in sb_tables:
                            mt = rt_max_time2.get(tuple(t.split(".", 1)))
                            if mt is None:
                                continue
                            if mt.tzinfo is None:
                                mt = mt.replace(tzinfo=TAIPEI_TZ)
                            if (now_tw_c - mt).total_seconds() / 60 < threshold_min:
                                b_ok = True
                                break
                    else:
                        b_ok = any(rt_24h_count.get(tuple(t.split(".", 1)), 0) > 0 for t in sb_tables)
                else:
                    b_ok = True
                has_daily = any(p.get("expected_daily") for p in cfg.get("s3_prefixes", []))
                if has_daily:
                    latest = s3_dates2.get(name)
                    expected = _expected_archive_date(cfg, now_tw_c)
                    c_ok = latest is not None and latest >= expected
                else:
                    c_ok = True
                if not (b_ok and c_ok):
                    cross_break += 1
        except Exception:
            pass

        # 判定 verdict
        if sb_critical_bad or s3_critical_severe or vm_lost > 0 or disk_severity == "critical":
            verdict = "🔴 *嚴重*（需要處理）"
        elif (
            sb_dead + sb_stale + sb_never + sb_err + s3_stale + cross_break + collector_err
        ) > 0 or disk_severity in {"warning", "unknown"}:
            verdict = "🟡 *有問題*（非 critical）"
        else:
            verdict = "🟢 *正常*（全綠）"

        parts = [f"\n🩺 *昨日健診*：{verdict}"]
        parts.append(
            f"  SB: {sb_dead} DEAD / {sb_stale} STALE / {sb_never} NEVER / {sb_err} ERR"
        )
        parts.append(
            f"  S3 落後: {s3_stale} | 跨層斷層: {cross_break} | VM 失聯: {vm_lost}"
        )
        parts.append(f"  Collector 昨天有錯誤: {collector_err} 個")
        if disk_message:
            parts.append(f"  檔案系統: {disk_message}")
        parts.append("  詳情見下方各區塊；待辦見「今日 Action」")
        return "\n".join(parts)

    @staticmethod
    def _freshness_checked(tables: list[dict], now: datetime | None = None) -> list[dict]:
        """要做「多久沒新資料」停更判斷的表；口徑與精簡版 _stale_tables 相同
        （monitoring.stale_check_skip_reason：事件驅動、季節外、已停用的不判）。

        事件驅動表（災害示警、落雷、海嘯…）沒有事件就沒有新列，看表的最新時間
        分不出「收集器正常、只是沒事件」與「停擺」；後者由即時告警
        （tasks/staleness_watch 看最後成功執行）與「收集狀態」負責。
        """
        from tasks import monitoring
        try:
            cmap = monitoring.load_cross_layer_map()
        except Exception as e:
            print(f"⚠️ 讀 cross_layer_map 失敗，停用判斷略過: {e}")
            cmap = {}
        return [t for t in tables if monitoring.stale_check_skip_reason(t, cmap, now) is None]

    def _section_collector_status(self) -> str:
        """收集器狀態區塊"""
        normal = []
        has_errors = []
        silent = []

        # 使用 tz-aware now，因 collector.last_run 是 tz-aware（Asia/Taipei）
        now = datetime.now(TAIPEI_TZ)
        # 錯誤數用「昨天」（alert_state.json，台北日界線），不再用進程啟動以來的累計，
        # 否則有錯過的 collector 會一直掛在日報上
        errors_y = self._errors_yesterday()

        for c in self.collectors:
            status = c.get_status()
            name = status['name']
            run_count = status['run_count']
            error_count = errors_y.get(name, 0)
            last_run = status['last_run']

            # 檢查是否靜默（超過預期間隔 2 倍）
            is_silent = False
            if last_run:
                last_dt = datetime.fromisoformat(last_run)
                silence_threshold = timedelta(minutes=c.interval_minutes * 2)
                if now - last_dt > silence_threshold:
                    is_silent = True

            if is_silent:
                last_str = datetime.fromisoformat(last_run).strftime('%m-%d %H:%M')
                silent.append(f"  `{name}`: 最後執行 {last_str}")
            elif error_count > 0:
                has_errors.append(f"  `{name}`: 昨天 {error_count} 次錯誤（進程啟動以來共跑 {run_count} 次）")
            else:
                normal.append(f"`{name}` {run_count}次")

        total = len(self.collectors)
        parts = []

        if normal:
            parts.append(f"✅ *正常運作* ({len(normal)}/{total})")
            # 正常的用一行顯示，節省空間
            parts.append(f"  {' | '.join(normal)}")

        if has_errors:
            parts.append(f"\n⚠️ *昨天有錯誤* ({len(has_errors)}/{total})")
            parts.extend(has_errors)

        if silent:
            parts.append(f"\n❌ *疑似停止* ({len(silent)}/{total})")
            parts.extend(silent)

        return '\n'.join(parts)

    def _section_supabase_realtime(self) -> str:
        """Supabase realtime 表寫入新鮮度（一次 RPC 撈全表）"""
        from tasks import monitoring

        all_tables = monitoring.load_realtime_tables()
        if not all_tables:
            return "\n📦 *Supabase realtime*\n  config/realtime_tables.yaml 為空"
        tables = self._freshness_checked(all_tables)
        skipped = len(all_tables) - len(tables)

        results = monitoring.query_realtime_health(tables)
        if not results:
            return "\n📦 *Supabase realtime*\n  RPC 撈不到資料（檢查 migration 149 是否套用）"

        # join 回 expected_interval
        meta = {(t["schema"], t["table"]): t for t in tables}
        now = datetime.now(TAIPEI_TZ)
        buckets = {"DEAD": [], "STALE": [], "NEVER": [], "OK_CRITICAL": [], "ERR": []}
        ok_count = 0
        for r in results:
            t = meta.get((r["schema"], r["table"]), {})
            interval = t.get("expected_interval_min", 60)
            critical = t.get("critical", False)
            if r.get("error"):
                buckets["ERR"].append((r, t))
                continue
            status, age_min = monitoring.classify_freshness(r["max_time"], interval, now)
            if status == "OK":
                ok_count += 1
                if critical:
                    buckets["OK_CRITICAL"].append((r, t, age_min))
            elif status == "NEVER":
                buckets["NEVER"].append((r, t))
            else:
                buckets[status].append((r, t, age_min))

        parts = [f"\n📦 *Supabase realtime* ({len(results)} 表 / {ok_count} OK)"]

        def _fmt(r, t, age_min=None):
            tag = "⚠️" if t.get("critical") else ""
            label = f"`{r['schema']}.{r['table']}`{tag}"
            if age_min is None:
                return label
            return f"{label} 落後 {age_min} 分"

        if buckets["DEAD"]:
            parts.append("  🔴 DEAD（>12x interval）")
            for r, t, age in buckets["DEAD"][:8]:
                parts.append(f"    {_fmt(r, t, age)}")
        if buckets["STALE"]:
            parts.append("  🟡 STALE（>3x interval）")
            for r, t, age in buckets["STALE"][:8]:
                parts.append(f"    {_fmt(r, t, age)}")
        if buckets["NEVER"]:
            parts.append("  ⚪ NEVER（無資料）")
            for r, t in buckets["NEVER"][:8]:
                parts.append(f"    {_fmt(r, t)}")
        if buckets["ERR"]:
            parts.append("  ❌ ERR")
            for r, t in buckets["ERR"][:5]:
                parts.append(f"    {_fmt(r, t)}: {r['error'][:60]}")

        if not any(buckets[k] for k in ("DEAD", "STALE", "NEVER", "ERR")):
            parts.append("  ✅ 全部 OK")
        if skipped:
            parts.append(f"  ⏸ 另 {skipped} 表不判停更（事件驅動／季節外／停用；"
                         "收集器有沒有在跑看「收集狀態」與即時告警）")
        return "\n".join(parts)

    def _section_gfw_hourly_publish(self) -> str:
        """Report GFW's last attempt separately from the current CDN release."""
        from tasks import monitoring

        health = monitoring.query_gfw_hourly_publish_health()
        state = health.get("state", "UNKNOWN")
        emoji = "✅" if state == "OK" else ("🔴" if health.get("level") == "critical" else "🟡")

        def _utc(value):
            if not isinstance(value, datetime):
                return "—"
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

        parts = [f"\n🐟 *GFW 發布健康* {emoji} {state}"]
        parts.append(
            "  最近嘗試: "
            f"{health.get('latest_attempt_status') or '—'} / "
            f"{_utc(health.get('latest_attempt_started_at'))}"
        )
        parts.append(
            "  最近成功 current: "
            f"{_utc(health.get('published_at'))} / 資料 UTC 日期 "
            f"{health.get('latest_complete_date') or '—'}"
        )
        if health.get("attempt_age_hours") is not None:
            parts.append(f"  最近嘗試已 {health['attempt_age_hours']:.1f}h")
        if health.get("success_age_hours") is not None:
            parts.append(f"  最近成功已 {health['success_age_hours']:.1f}h")
        if health.get("source_age_days") is not None:
            parts.append(
                f"  來源落後 {health['source_age_days']}d "
                f"（允許 {health.get('source_lag_days', 5)}d；非前端 7d 視窗）"
            )
        if health.get("error_type"):
            parts.append(f"  查詢狀態: {health['error_type']}")
        return "\n".join(parts)

    def _section_backup_health(self) -> str:
        """Supabase → S3 備份系統健康度（metadata.backup_audit_log + backup_state）"""
        from tasks import monitoring

        data = monitoring.query_backup_health()
        if data is None:
            return "\n🗄️ *Supabase 備份*\n  撈不到 backup_audit_log（migration 250 套了嗎？）"

        sev = data['severity_24h']
        ok = sev.get('ok', 0)
        info = sev.get('info', 0)
        warn = sev.get('warn', 0)
        crit = sev.get('critical', 0)
        tracked = data['static_tracked']
        total_mb = data['static_total_kb'] / 1024
        oldest = data['oldest_snapshot_age_days']

        head_emoji = "✅" if crit == 0 and warn == 0 else ("🟡" if crit == 0 else "🔴")
        parts = [f"\n🗄️ *Supabase 備份* {head_emoji}"]
        parts.append(
            f"  24h: ✅ {ok} / ℹ️ {info} / ⚠️ {warn} / 🔴 {crit}"
        )
        parts.append(
            f"  靜態追蹤: {tracked} 表 / {total_mb:.1f} MB"
            + (f" / 最舊快照 {oldest}d" if oldest is not None else "")
        )

        # last run per kind
        last = data['last_run_per_kind']
        if last:
            now = datetime.now(TAIPEI_TZ)
            line = []
            for kind in ('static_snapshot', 'realtime_snapshot', 'reconcile'):
                ts = last.get(kind)
                if ts:
                    if ts.tzinfo is None:
                        ts = ts.replace(tzinfo=TAIPEI_TZ)
                    hrs = int((now - ts).total_seconds() / 3600)
                    line.append(f"{kind.replace('_snapshot','').replace('_',' ')}={hrs}h")
                else:
                    line.append(f"{kind.replace('_snapshot','').replace('_',' ')}=–")
            parts.append("  最近: " + " | ".join(line))

        if data['top_critical']:
            parts.append("  🔴 critical (近 24h, 取 5):")
            for schema_n, table_n, code, msg in data['top_critical']:
                label = f"{schema_n}.{table_n}" if schema_n and table_n else "(global)"
                parts.append(f"    `{label}` [{code}] {msg}")

        return "\n".join(parts)

    def _section_retention_coverage(self) -> str:
        """Supabase retention 覆蓋檢查 — 列出沒被 pg_cron cleanup 蓋到的表。

        呼叫 metadata.check_retention_coverage()（gis-platform 部署的 DB 函數）；
        函數未部署時優雅降級，不影響整份日報。
        """
        from tasks import monitoring

        result = monitoring.query_retention_coverage()
        status = result.get("status")
        if status == "not_deployed":
            return (
                "\n🧹 *Retention 覆蓋*\n"
                "  ⚪ 檢查函數未部署（metadata.check_retention_coverage，見 gis-platform migration）"
            )
        if status != "ok":
            return f"\n🧹 *Retention 覆蓋*\n  查詢失敗: {result.get('message', '?')}"

        rows = result.get("rows") or []
        if not rows:
            return "\n🧹 *Retention 覆蓋*\n  ✅ 所有表都有 retention 覆蓋"

        parts = [f"\n🧹 *Retention 覆蓋* ⚠️ ({len(rows)} 表缺覆蓋)"]
        for table_name, issue in rows[:10]:
            parts.append(f"    `{table_name}` {issue}")
        if len(rows) > 10:
            parts.append(f"    …另有 {len(rows) - 10} 筆")
        return "\n".join(parts)

    def _section_s3_archives(self) -> str:
        """每 collector S3 archives 心跳 — 解 flight_fr24 silent fail 32 天那種"""
        from tasks import monitoring

        cmap = monitoring.load_cross_layer_map()
        if not cmap:
            return "\n📦 *S3 archives*\n  cross_layer_map.yaml 為空"

        latest_dates = monitoring.list_archive_dates_per_collector()
        now_tw = datetime.now(TAIPEI_TZ)
        today = now_tw.strftime("%Y-%m-%d")

        stale = []   # 應有但落後
        ok = []
        missing = [] # 應有但完全沒有
        ignored = 0  # disabled / expected_daily=false

        for name, cfg in cmap.items():
            if not cfg.get("enabled"):
                ignored += 1
                continue
            for s3p in cfg.get("s3_prefixes", []):
                if not s3p.get("expected_daily"):
                    ignored += 1
                    continue
                last = latest_dates.get(name)
                expected = _expected_archive_date(cfg, now_tw)
                if last is None:
                    missing.append((name, cfg))
                elif last < expected:
                    days_behind = (
                        datetime.strptime(expected, "%Y-%m-%d")
                        - datetime.strptime(last, "%Y-%m-%d")
                    ).days
                    stale.append((name, cfg, last, days_behind))
                else:
                    ok.append(name)
                break  # 一個 collector 只看第一個 expected_daily prefix

        parts = [f"\n☁️ *S3 archives* ({len(ok)} OK / {len(stale) + len(missing)} 異常)"]
        if missing:
            parts.append("  ⚪ 從未歸檔")
            for name, cfg in missing[:8]:
                tag = " ⚠️" if cfg.get("critical") else ""
                parts.append(f"    `{name}`{tag}")
        if stale:
            parts.append("  🔴 落後")
            for name, cfg, last, days in sorted(stale, key=lambda x: -x[3])[:8]:
                tag = " ⚠️" if cfg.get("critical") else ""
                parts.append(f"    `{name}`{tag} 最新 {last}（落後 {days} 天）")
        if not stale and not missing:
            parts.append("  ✅ 全部 enabled+expected_daily 的 collector 都有昨日歸檔")
        return "\n".join(parts)

    def _section_cross_layer(self) -> str:
        """跨層一致性：collector heartbeat × Supabase × S3 三向交叉。

        對每個 enabled collector，三層都要動才算 OK：
          [A] collector last_run / last_success（in-memory，有則用）
          [B] Supabase 對應的 history table 有 24h 寫入
          [C] S3 archives 有昨天的 tar.gz（expected_daily=true 才檢查）
        """
        from tasks import monitoring

        cmap = monitoring.load_cross_layer_map()
        if not cmap:
            return "\n🔁 *跨層一致性*\n  cross_layer_map.yaml 為空"

        # 預先撈 SB / S3 兩層全量
        rt_tables = monitoring.load_realtime_tables()
        rt_results = monitoring.query_realtime_health(rt_tables) if rt_tables else []
        rt_24h_count = {(r["schema"], r["table"]): r.get("count_24h", 0) for r in rt_results}
        # 低頻 collector（>=12h）24h 窗常常 0 筆是正常；用 max_time 寬鬆判斷
        rt_max_time = {(r["schema"], r["table"]): r.get("max_time") for r in rt_results}
        # 事件驅動表沒事件就沒新列，[B] 看不出停擺 → 不列入 [B]，收集器有沒有在跑由 [A] 判斷
        event_keys = _event_driven_keys(rt_tables)
        s3_dates = monitoring.list_archive_dates_per_collector()
        now_tw = datetime.now(TAIPEI_TZ)

        # 收集器 in-memory 狀態（last_success_at）
        collector_state: dict[str, datetime | None] = {}
        for c in self.collectors:
            collector_state[c.name] = getattr(c, "last_success_at", None)

        misaligned = []  # [(name, [A?, B?, C?, reason]), ...]
        ok_count = 0
        for name, cfg in cmap.items():
            if not cfg.get("enabled"):
                continue
            # [A] collector heartbeat — 寬鬆判斷（in-memory 失憶就略過 A，不算問題）
            a_ok = True
            if name in collector_state:
                last = collector_state[name]
                if last is not None:
                    age_min = (now_tw - last).total_seconds() / 60
                    a_ok = age_min < cfg["expected_interval_min"] * 3
            # [B] SB 寫入：高頻看 24h count；低頻（interval >= 720 分）看 max_time 是否在 3x interval 內
            sb_tables = [t for t in cfg.get("supabase_tables") or []
                         if tuple(t.split(".", 1)) not in event_keys]
            if sb_tables:
                interval = cfg.get("expected_interval_min", 60)
                if interval >= 720:
                    # 低頻：rail_timetable / earthquake 這種 1 天 1 次的，用 max_time 判斷
                    threshold_min = max(interval * 3, 1440)
                    b_ok = False
                    for t in sb_tables:
                        mt = rt_max_time.get(tuple(t.split(".", 1)))
                        if mt is None:
                            continue
                        if mt.tzinfo is None:
                            mt = mt.replace(tzinfo=TAIPEI_TZ)
                        if (now_tw - mt).total_seconds() / 60 < threshold_min:
                            b_ok = True
                            break
                else:
                    b_ok = any(rt_24h_count.get(tuple(t.split(".", 1)), 0) > 0 for t in sb_tables)
            else:
                b_ok = True  # 沒設 SB 表就略過
            # [C] S3 archive：以 archive_lag_days 推算今天該有的最新日期
            has_daily_prefix = any(p.get("expected_daily") for p in cfg.get("s3_prefixes", []))
            if has_daily_prefix:
                latest = s3_dates.get(name)
                expected = _expected_archive_date(cfg, now_tw)
                c_ok = latest is not None and latest >= expected
            else:
                c_ok = True
            if a_ok and b_ok and c_ok:
                ok_count += 1
            else:
                misaligned.append((name, cfg, a_ok, b_ok, c_ok))

        parts = [f"\n🔁 *跨層一致性* ({ok_count} OK / {len(misaligned)} 斷層)"]
        if not misaligned:
            parts.append("  ✅ 所有 enabled collector 三層都對齊")
            return "\n".join(parts)

        for name, cfg, a_ok, b_ok, c_ok in misaligned[:8]:
            tag = " ⚠️" if cfg.get("critical") else ""
            flags = "".join(["A" if a_ok else "a", "B" if b_ok else "b", "C" if c_ok else "c"])
            parts.append(f"  🔴 `{name}`{tag} [{flags}] {self._cross_layer_diagnosis(a_ok, b_ok, c_ok)}")
        return "\n".join(parts)

    @staticmethod
    def _cross_layer_diagnosis(a: bool, b: bool, c: bool) -> str:
        """用文字描述 (A,B,C) 斷在哪。大寫=OK 小寫=異常。"""
        if not a and not b and not c:
            return "三層全斷（collector 沒跑 → SB / S3 全停）"
        if not a and not b:
            return "collector + SB 雙斷（極可能完全沒跑）"
        if not c and a and b:
            return "SB / collector 動但 S3 archive 沒上（archive task silent fail）"
        if not b and a and c:
            return "S3 動但 SB 停寫（transform/connection 異常）"
        if not a and b:
            return "SB 有寫但 collector 失憶（可能剛重啟）"
        return "至少一層 missing"

    def _section_external_vm_health(self) -> str:
        """從 s3://.../_external_vm_health/<host>/YYYY-MM-DD.json 撈所有 VM 心跳。

        無 snapshot = 該 VM 失聯（snapshot age > 26h）。
        每 host 列：uptime / load / disk / 各 collector 24h 成功率 / outbound 健檢。
        """
        from tasks import monitoring

        snapshots = monitoring.list_vm_health_snapshots(max_age_hours=26)
        if not snapshots:
            return "\n🖥️ *HiCloud VM 健康*\n  尚未收到任何 VM snapshot（external/_shared/ 未部署？）"

        parts = ["\n🖥️ *HiCloud VM 健康*"]
        for entry in snapshots:
            host = entry["host"]
            if entry["is_lost"] or entry["snapshot"] is None:
                parts.append(f"  🔴 `{host}` 失聯（snapshot age {entry['age_hours']:.0f}h）")
                continue
            snap = entry["snapshot"]
            sys_ = snap.get("system", {})
            disk = sys_.get("disk_used_pct")
            load = sys_.get("load_avg_1m")
            up = sys_.get("uptime_days")
            mem = sys_.get("mem_available_mb")
            mem_txt = f"{mem} MB" if mem is not None else "n/a"  # 舊 snapshot 或讀不到：顯示 n/a，不當成 0
            egress = snap.get("egress_ip", "?")
            alerts = snap.get("alerts") or []
            warnings = snap.get("warnings") or []
            flag = "🔴" if alerts else ("🟡" if warnings else "🟢")
            parts.append(
                f"  {flag} `{host}` ({egress}) up {up}d / load {load} / mem avail {mem_txt} / disk {disk}%"
            )
            # VM 端告警（health_report.run_checks：磁碟 >80%、歸檔滯留；收集器 status_file 的紅燈）
            for alert in alerts:
                parts.append(f"    🔴 {alert}")
            # 黃燈（收集器 status_file 的 warnings，例：fire119 解析失敗、連續 0 筆）
            for warning in warnings:
                parts.append(f"    🟡 {warning}")

            for cname, c in (snap.get("collectors") or {}).items():
                if "error" in c:
                    parts.append(f"    ⚠️ `{cname}` log 讀取失敗: {c['error']}")
                    continue
                # 本機 audit 欄位（來自 local_audit_push）
                if "audit" in c:
                    audit = c["audit"]
                    if "error" in audit:
                        parts.append(f"    ⚠️ `{cname}` audit 失敗: {audit['error']}")
                    else:
                        s = audit.get("summary", {})
                        grade_emoji = {"pass": "✓", "warn": "🟡", "fail": "🔴"}.get(s.get("grade"), "❔")
                        parts.append(
                            f"    {grade_emoji} `{cname}` audit grade={s.get('grade')} "
                            f"compliance={s.get('compliance_pct')}% coverage={s.get('coverage_pct')}% "
                            f"fatal={audit.get('fatal_count')} warn={audit.get('warn_count')}"
                        )
                    continue
                # 本機 git status 欄位
                if "branch" in c:
                    dirty = c.get("dirty_files", 0)
                    ahead = c.get("ahead_of_remote", 0) or 0
                    flag = "✓" if dirty == 0 and ahead == 0 else "🟡"
                    extras = []
                    if dirty:
                        extras.append(f"dirty={dirty}")
                    if ahead:
                        extras.append(f"ahead={ahead}")
                    extras_str = " " + " ".join(extras) if extras else ""
                    parts.append(f"    {flag} `{cname}` {c['branch']}{extras_str}")
                    continue
                # VM 端 collector 統計
                runs = c.get("runs_24h", 0)
                ok = c.get("success_24h", 0)
                last = c.get("last_success_at") or "?"
                last_short = last.split("T")[1][:5] if "T" in last else last
                last_count = c.get("last_count")
                snap_mb = c.get("snapshot_dir_mb")
                cnt_str = f" {last_count}" if last_count else ""
                rate = "✓" if runs and ok / runs >= 0.95 else "⚠️"
                parts.append(
                    f"    {rate} `{cname}` {ok}/{runs}  最後 {last_short}{cnt_str}  snapshot {snap_mb}MB"
                )

            ob = snap.get("outbound_health") or {}
            bad = [k for k, v in ob.items() if v.get("http_status") is None and v.get("tcp_ms") is None]
            if bad:
                parts.append(f"    🔴 outbound 異常: {', '.join(bad)}")
            elif ob:
                parts.append(f"    ✓ outbound {len(ob)}/{len(ob)} OK")
        return "\n".join(parts)

    def _section_anomaly_trend(self) -> str:
        """異常 rolling 7 天趨勢 + D1/D3/D7 去重提醒。

        本輪偵測到的異常：
          - SB DEAD/STALE/NEVER 的 table
          - S3 expected_daily 缺檔的 collector
          - 跨層斷層的 collector
        以 anomaly id 標記，存 data/anomaly_state.json，分新發生/持續/已修復。
        """
        from tasks import monitoring

        # 偵測本輪所有異常（與上面 sections 邏輯一致，重跑一次）
        current: set[str] = set()

        # SB（與精簡版同口徑：事件驅動／季節外／停用的表不判停更）
        rt_tables = self._freshness_checked(monitoring.load_realtime_tables())
        rt_meta = {(t["schema"], t["table"]): t for t in rt_tables}
        for r in monitoring.query_realtime_health(rt_tables) if rt_tables else []:
            if r.get("error"):
                current.add(f"sb:{r['schema']}.{r['table']}:err")
                continue
            t = rt_meta.get((r["schema"], r["table"]), {})
            status, _ = monitoring.classify_freshness(r["max_time"], t.get("expected_interval_min", 60))
            if status in ("DEAD", "STALE", "NEVER"):
                current.add(f"sb:{r['schema']}.{r['table']}:{status.lower()}")

        # S3（吃 archive_lag_days）
        cmap = monitoring.load_cross_layer_map()
        s3_dates = monitoring.list_archive_dates_per_collector()
        now_tw_a = datetime.now(TAIPEI_TZ)
        for name, cfg in cmap.items():
            if not cfg.get("enabled"):
                continue
            for s3p in cfg.get("s3_prefixes", []):
                if not s3p.get("expected_daily"):
                    continue
                last = s3_dates.get(name)
                expected = _expected_archive_date(cfg, now_tw_a)
                if last is None:
                    current.add(f"s3:{name}:missing")
                elif last < expected:
                    current.add(f"s3:{name}:stale")
                break

        # update state（檔案讀寫失敗時 silently 空 dict）
        new_ones, persistent, resolved = monitoring.update_anomaly_state(current)
        state = monitoring.load_anomaly_state()

        parts = [f"\n📈 *異常 7 天趨勢* (新 {len(new_ones)} / 持續 {len(persistent)} / 已修復 {len(resolved)})"]
        if new_ones:
            parts.append("  🆕 新發生")
            for aid in sorted(new_ones)[:8]:
                parts.append(f"    `{aid}`")
        if resolved:
            parts.append("  ✅ 已修復")
            for aid in sorted(resolved)[:6]:
                parts.append(f"    `{aid}`")
        # 持續中：依 D1/D3/D7 規則篩選提報
        notify_persistent = [aid for aid in persistent if monitoring.should_notify_persistent(aid, state)]
        if notify_persistent:
            parts.append("  ⏳ 持續中（D1/D3/D7 提醒）")
            for aid in sorted(notify_persistent)[:6]:
                entry = state.get(aid, {})
                first = entry.get("first_seen", "?")
                parts.append(f"    `{aid}` 自 {first}")
        elif persistent:
            silent_count = len(persistent) - len(notify_persistent)
            parts.append(f"  ⏳ 另有 {silent_count} 個持續異常（非 D1/D3/D7 靜音）")
        if not (new_ones or resolved or notify_persistent or persistent):
            parts.append("  ✅ 無異常")
        return "\n".join(parts)

    def _section_file_stats(self) -> str:
        """本地檔案統計區塊"""
        data_dir = config.LOCAL_DATA_DIR
        if not data_dir.exists():
            return "\n📁 *本地檔案*\n  資料目錄不存在"

        total_files = 0
        total_size = 0
        today_files = 0
        collector_stats = []
        today_str = datetime.now().strftime('%Y/%m/%d')

        for collector_dir in sorted(data_dir.iterdir()):
            if not collector_dir.is_dir() or collector_dir.name == '.archive-receipts':
                continue

            # 計算所有 JSON（排除 latest.json）
            files = [f for f in collector_dir.glob('**/*.json') if f.name != 'latest.json']
            size = sum(f.stat().st_size for f in files)
            count = len(files)

            # 計算今日檔案
            today_dir = collector_dir / today_str
            today_count = len(list(today_dir.glob('*.json'))) if today_dir.exists() else 0

            total_files += count
            total_size += size
            today_files += today_count

            if count > 0:
                collector_stats.append(f"`{collector_dir.name}` {count}")

        size_mb = total_size / (1024 * 1024)

        parts = [
            f"\n📁 *本地檔案*",
            f"  總計: *{total_files}* 個 ({size_mb:.1f} MB)",
            f"  今日新增: *{today_files}* 個",
        ]
        if collector_stats:
            parts.append(f"  {' | '.join(collector_stats)}")

        pressure = self._filesystem_pressure()
        if pressure:
            parts.append(f'  {pressure}')
        return '\n'.join(parts)

    def _section_s3_stats(self) -> str:
        """S3 儲存統計區塊"""
        if not config.S3_BUCKET:
            return "\n☁️ *S3 儲存*\n  未設定"

        try:
            from storage.s3 import S3Storage
            s3 = S3Storage()
            stats = s3.get_bucket_stats()
        except Exception as e:
            return f"\n☁️ *S3 儲存*\n  查詢失敗: {e}"

        total_objects = stats['total_objects']
        total_gb = stats['total_size_bytes'] / (1024 ** 3)

        # 費用估算：若有 by_storage_class 就分層估，否則 fallback 成 Standard 單一價
        price_table = getattr(config, 'S3_PRICE_BY_STORAGE_CLASS', None) or {}
        by_sc = stats.get('by_storage_class') or {}
        if by_sc and price_table:
            estimated_cost = sum(
                (info['size_bytes'] / (1024 ** 3))
                * price_table.get(sc, config.S3_PRICE_PER_GB)
                for sc, info in by_sc.items()
            )
        else:
            estimated_cost = total_gb * config.S3_PRICE_PER_GB

        parts = [
            f"\n☁️ *S3 儲存* ({config.S3_BUCKET})",
            f"  總計: *{total_objects}* 個物件 ({total_gb:.2f} GB)",
            f"  估算月費: *${estimated_cost:.2f}* USD（含 Lifecycle 分層折扣）",
        ]

        # 若有 lifecycle 分層，顯示各 class 的佔比
        if by_sc and len(by_sc) > 1:
            sc_items = sorted(by_sc.items(), key=lambda x: x[1]['size_bytes'], reverse=True)
            tiers = []
            for sc, info in sc_items:
                sc_gb = info['size_bytes'] / (1024 ** 3)
                if sc_gb < 0.01:
                    continue
                tiers.append(f"{sc} {sc_gb:.2f}GB")
            if tiers:
                parts.append(f"  分層: {' | '.join(tiers)}")

        # 按收集器顯示（只顯示前幾大的）
        by_collector = stats['by_collector']
        if by_collector:
            sorted_collectors = sorted(
                by_collector.items(),
                key=lambda x: x[1]['size_bytes'],
                reverse=True
            )
            top_items = []
            for name, info in sorted_collectors[:5]:
                size_mb = info['size_bytes'] / (1024 ** 2)
                top_items.append(f"`{name}` {size_mb:.0f}MB")
            parts.append(f"  {' | '.join(top_items)}")

        return '\n'.join(parts)

    def _section_archive(self) -> str:
        """歸檔結果區塊"""
        parts = [f"\n📦 *歸檔結果* ({config.ARCHIVE_TIME})"]

        if self.last_archive_result:
            archive = self.last_archive_result.get('archive', {})
            cleanup = self.last_archive_result.get('cleanup', {})
            uploaded = archive.get('uploaded', 0)
            skipped = archive.get('skipped', 0)
            failed = archive.get('failed', 0)
            deleted = cleanup.get('deleted', 0)

            parts.append(f"  上傳: {uploaded} 個 | 跳過: {skipped} 個 | 失敗: {failed} 個")
            parts.append(f"  清理: 刪除 {deleted} 個本地目錄")
        else:
            parts.append(f"  昨日無歸檔記錄")

        return '\n'.join(parts)

    def _section_system_info(self) -> str:
        """系統資訊區塊"""
        uptime = datetime.now() - self._start_time
        days = uptime.days
        hours = uptime.seconds // 3600

        # 磁碟使用
        data_dir = config.LOCAL_DATA_DIR
        used_mb = 0
        if data_dir.exists():
            used_mb = sum(
                f.stat().st_size for f in data_dir.glob('**/*') if f.is_file()
            ) / (1024 * 1024)

        parts = [
            f"\n⚙️ *系統資訊*",
            f"  運行時間: {days}天{hours}小時",
            f"  本地磁碟: {used_mb:.0f} MB",
        ]

        return '\n'.join(parts)

    def _section_cost_trend(self) -> str:
        """S3 月增量趨勢（CloudWatch BucketSizeBytes）— 月增 > 20% 標警"""
        if not config.S3_BUCKET:
            return "\n💰 *成本趨勢*\n  S3 未設定"
        try:
            import boto3
            cw = boto3.client(
                "cloudwatch",
                region_name=getattr(config, "S3_REGION", "ap-southeast-2"),
                aws_access_key_id=getattr(config, "S3_ACCESS_KEY", None),
                aws_secret_access_key=getattr(config, "S3_SECRET_KEY", None),
            )
        except Exception as exc:
            return f"\n💰 *成本趨勢*\n  CloudWatch 連線失敗: {exc}"

        now = datetime.now(TAIPEI_TZ)
        # 取近 35 天的 BucketSizeBytes 日資料
        try:
            r = cw.get_metric_statistics(
                Namespace="AWS/S3",
                MetricName="BucketSizeBytes",
                Dimensions=[
                    {"Name": "BucketName", "Value": config.S3_BUCKET},
                    {"Name": "StorageType", "Value": "StandardStorage"},
                ],
                StartTime=now - timedelta(days=35),
                EndTime=now,
                Period=86400,
                Statistics=["Maximum"],
            )
        except Exception as exc:
            return f"\n💰 *成本趨勢*\n  查詢失敗: {exc}"

        points = sorted(r.get("Datapoints", []), key=lambda x: x["Timestamp"])
        return _cost_trend_text(points)

    def _section_today_action(self) -> str:
        """規則式推薦：根據其他 section 偵測到的問題，給出 1-3 件今天最該做的事"""
        from tasks import monitoring

        actions: list[str] = []

        disk_severity, disk_message = self._filesystem_pressure_state()
        if disk_severity == "critical":
            actions.append(f"立即清理或擴充共享檔案系統（{disk_message}）")

        # 1. SB DEAD 表（critical 優先；事件驅動／季節外／停用的表不判停更）
        rt_tables = self._freshness_checked(monitoring.load_realtime_tables())
        rt_meta = {(t["schema"], t["table"]): t for t in rt_tables}
        for r in monitoring.query_realtime_health(rt_tables) if rt_tables else []:
            if r.get("error"):
                continue
            t = rt_meta.get((r["schema"], r["table"]), {})
            status, age = monitoring.classify_freshness(r["max_time"], t.get("expected_interval_min", 60))
            if status == "DEAD" and t.get("critical"):
                actions.append(f"修 `{r['schema']}.{r['table']}` (DEAD 超過 {age} 分，critical)")
                break  # 只取最嚴重的一個

        # 2. S3 archives 落後（吃 archive_lag_days，避免 HiCloud VM 7 天延遲被誤判）
        cmap = monitoring.load_cross_layer_map()
        s3_dates = monitoring.list_archive_dates_per_collector()
        now_tw = datetime.now(TAIPEI_TZ)
        for name, cfg in cmap.items():
            if not cfg.get("enabled") or not cfg.get("critical"):
                continue
            for sp in cfg.get("s3_prefixes", []):
                if not sp.get("expected_daily"):
                    continue
                last = s3_dates.get(name)
                expected = _expected_archive_date(cfg, now_tw)
                if last and last < expected:
                    days = (
                        datetime.strptime(expected, "%Y-%m-%d")
                        - datetime.strptime(last, "%Y-%m-%d")
                    ).days
                    actions.append(f"檢查 `{name}` archive task（落後預期 {days} 天，最新 {last}）")
                    break
            if len(actions) >= 3:
                break

        # 3. VM 失聯
        for entry in monitoring.list_vm_health_snapshots(max_age_hours=26):
            if entry["is_lost"]:
                actions.append(f"檢查 HiCloud VM `{entry['host']}` 是否還活著（snapshot {entry['age_hours']:.0f}h 沒更新）")
                break

        # warning/unknown 的磁碟事項排在 critical 中斷之後，避免擠掉 VM 失聯
        if disk_severity == "warning":
            actions.append(f"規劃清理或擴充共享檔案系統（{disk_message}）")
        elif disk_severity == "unknown":
            actions.append(f"檢查共享檔案系統容量監控（{disk_message}）")

        # 4. 異常持續 > 7 天但未修
        state = monitoring.load_anomaly_state()
        old_anomalies = [
            aid for aid, e in state.items()
            if (datetime.now(TAIPEI_TZ) - datetime.strptime(e["first_seen"], "%Y-%m-%d").replace(tzinfo=TAIPEI_TZ)).days >= 7
        ]
        if old_anomalies:
            actions.append(f"清舊異常 — {len(old_anomalies)} 個已持續 ≥7 天（例 `{old_anomalies[0]}`）")

        if not actions:
            return "\n🎯 *今日 Action*\n  ✅ 沒有需要立即處理的事，安心睡覺"
        return "\n🎯 *今日 Action*\n" + "\n".join(f"  {i+1}. {a}" for i, a in enumerate(actions[:3]))

    def _filesystem_pressure_state(self) -> tuple[str, str]:
        """Return severity and message for shared filesystem capacity."""
        try:
            disk = shutil.disk_usage(config.LOCAL_DATA_DIR)
        except OSError:
            return "unknown", "⚠️ 無法讀取檔案系統容量"
        usable = disk.used + disk.free
        if usable <= 0:
            return "unknown", "⚠️ 檔案系統可用總容量為 0"
        used_percent = disk.used * 100 / usable
        free_mb = disk.free / (1024 * 1024)
        if used_percent >= DISK_CRITICAL_PERCENT:
            return "critical", f"🚨 共享檔案系統容量嚴重不足: {used_percent:.1f}% 已用，剩餘 {free_mb:.1f} MB"
        if used_percent >= DISK_WARN_PERCENT:
            return "warning", f"⚠️ 共享檔案系統容量警告: {used_percent:.1f}% 已用，剩餘 {free_mb:.1f} MB"
        return "ok", ""

    def _filesystem_pressure(self) -> str:
        """Shared filesystem pressure, independently labelled from collector bytes."""
        return self._filesystem_pressure_state()[1]

    # ─────────────────────────────────────────────────────────
    # 一則式日報（Telegram）
    # ─────────────────────────────────────────────────────────

    @staticmethod
    def _errors_yesterday() -> dict:
        try:
            from utils import alerting
            return alerting.snapshot()["errors_yesterday"]
        except Exception as e:
            print(f"⚠️ 讀 alert_state 失敗: {e}")
            return {}

    def _silent_collectors(self, now: datetime) -> list[tuple[str, str, int]]:
        """超過 2 倍間隔沒跑的 collector：(name, 最後執行, 間隔分鐘)。只給日報，不另送。"""
        out = []
        for c in self.collectors:
            last_run = c.get_status().get("last_run")
            if not last_run:
                continue
            last_dt = datetime.fromisoformat(last_run)
            if now - last_dt > timedelta(minutes=c.interval_minutes * 2):
                out.append((c.name, _human_ago(int((now - last_dt).total_seconds() // 60)),
                            c.interval_minutes))
        return out

    def _collector_data_mb(self) -> float:
        data_dir = config.LOCAL_DATA_DIR
        if not data_dir.exists():
            return 0.0
        return sum(f.stat().st_size for f in data_dir.glob('**/*') if f.is_file()) / (1024 * 1024)

    def _stale_tables(self, now: datetime) -> tuple[list[tuple[str, str, int, int]], bool, list[str]]:
        """STALE／DEAD 的表，依「落後倍數」排序。
        回傳 ([(中文名, 表短碼, 落後分, 應每分)], 有 critical DEAD／從未有資料, 問題行)。
        問題行：查詢失敗、從未有資料的表（判斷不了新鮮度，不能當正常），給「現在還壞的」。

        不做停更判斷的表（monitoring.stale_check_skip_reason）：
        已停用的收集器／外部 writer、事件驅動（有事件才寫；收集器有沒有在跑另由
        「收集器沒執行」與 alerting 負責）、active_window 季節外。
        """
        from tasks import monitoring
        tables = monitoring.load_realtime_tables()
        if not tables:
            return [], False, []
        try:
            cmap = monitoring.load_cross_layer_map()
        except Exception as e:
            print(f"⚠️ 讀 cross_layer_map 失敗，停用判斷略過: {e}")
            cmap = {}
        checked = [t for t in tables if monitoring.stale_check_skip_reason(t, cmap, now) is None]
        meta = {(t["schema"], t["table"]): t for t in checked}
        rows, critical_dead = [], False
        errored, never = [], []
        for r in monitoring.query_realtime_health(checked):
            t = meta.get((r["schema"], r["table"]))
            if t is None:
                continue
            code = r["table"] if r["schema"] == "live" else f"{r['schema']}.{r['table']}"
            name = t.get("label") or code
            if r.get("error"):
                errored.append(name)
                continue
            interval = t.get("expected_interval_min", 60)
            status, age = monitoring.classify_freshness(r["max_time"], interval, now)
            if status == "NEVER":
                never.append(name)
                critical_dead = critical_dead or bool(t.get("critical"))
            elif status in ("STALE", "DEAD"):
                rows.append((t.get("label") or "", code, age, interval))
                if status == "DEAD" and t.get("critical"):
                    critical_dead = True
        rows.sort(key=lambda x: x[2] / max(x[3], 1), reverse=True)
        problems = []
        if never:
            problems.append(f"🟡 {len(never)} 張表從未有資料：{_clip('、'.join(never), 60)}")
        if errored:
            problems.append(f"🟡 {len(errored)} 張表查不到新鮮度（查詢失敗）：{_clip('、'.join(errored), 60)}")
        return rows, critical_dead, problems

    def _routine_line(self, snap: dict, now: datetime) -> str:
        bits = []
        try:
            from tasks import backup_watch
            b = backup_watch.health_status()
            if b.get("enabled"):
                today = now.date().isoformat()
                bits.append("備份 ✅" if b.get("last_success_date") == today else "備份 ❌")
        except Exception:
            pass
        names = {"archive": "歸檔", "trails_export": "軌跡匯出", "global_event_months": "全球事件月檔"}
        for key, label in names.items():
            r = snap.get("routines", {}).get(key)
            if not r:
                continue
            bits.append(f"{label} {'✅' if r.get('ok') else '❌'} {r.get('summary', '')}".rstrip())
        try:
            disk = shutil.disk_usage(config.LOCAL_DATA_DIR)
            pct = disk.used * 100 / (disk.used + disk.free)
            bits.append(f"主機磁碟 {pct:.0f}%")
        except (OSError, ZeroDivisionError):
            bits.append("主機磁碟 ?")
        try:
            used_mb = self._collector_data_mb()
            if used_mb > config.DISK_ALERT_THRESHOLD_MB:
                bits.append(f"本機資料 {used_mb / 1024:.0f}GB（超過 {config.DISK_ALERT_THRESHOLD_MB / 1024:.0f}GB 門檻）")
        except OSError:
            pass
        return "🗄 例行：" + "  ".join(bits)

    def _build_compact_report(self, detail_key: str | None = None,
                              now: datetime | None = None) -> str:
        """手機一屏的日報。全綠 3 行內；有事時依「現在還壞的 → 昨天壞過 → 資料停更 → 例行」。"""
        from tasks import monitoring
        from utils import alerting

        now = now or datetime.now(TAIPEI_TZ)
        snap = alerting.snapshot(now)
        weekday = "一二三四五六日"[now.weekday()]
        header = f"☀️ Pulse 日報 {now:%m/%d}（週{weekday}）{self._tag()}"

        broken: list[str] = []
        known: list[str] = []  # cross_layer_map 標 known_issue：列出但不算要處理
        red = False
        try:
            known_issues = {n: str(c["known_issue"]) for n, c in monitoring.load_cross_layer_map().items()
                            if isinstance(c, dict) and c.get("known_issue")}
        except Exception as e:
            print(f"⚠️ 日報讀 known_issue 失敗: {e}")
            known_issues = {}
        for a in snap["active"]:
            if a["key"].startswith(("collector:", "stale:")) and a["name"] in known_issues:
                known.append(f"{alerting.display_name(a['name'])}：{_clip(known_issues[a['name']], 60)}"
                             f"（{a['duration']}）")
                continue
            red = red or a["level"] == alerting.RED
            dot = "🔴" if a["level"] == alerting.RED else "🟡"
            if a["key"].startswith("collector:"):
                broken.append(f"{dot} 收集器 {alerting.display_name(a['name'])} 壞 {a['duration']}"
                              f"（{_clip(a['text'], 50)}）")
            elif a["key"].startswith("stale:"):  # 太久沒新資料（tasks/staleness_watch）
                broken.append(f"{dot} {_clip(a['text'], 90)}")
            else:
                broken.append(f"{dot} {_clip(a['text'], 70)}（{a['duration']}）")
        active_names = {a["name"] for a in snap["active"]}
        for name, ago, interval in self._silent_collectors(now):
            if name not in active_names:
                broken.append(f"🟡 收集器 {alerting.display_name(name)} 已 {ago}沒執行"
                              f"（平常{_human_interval(interval)}）")
        try:  # 週一 DB 效能體檢（tasks/db_efficiency_audit；今天沒跑或全綠＝空）
            from tasks import db_efficiency_audit
            broken += db_efficiency_audit.report_lines_for_today(now)
        except Exception as e:
            print(f"⚠️ 日報讀 DB 體檢失敗: {e}")
        try:
            for entry in monitoring.list_vm_health_snapshots(max_age_hours=26):
                if entry["is_lost"] or entry["snapshot"] is None:
                    red = True
                    broken.append(f"🔴 HiCloud VM {entry['host']} 失聯 {entry.get('age_hours') or 0:.0f} 小時")
        except Exception as e:
            print(f"⚠️ 日報 VM 檢查失敗: {e}")
        severity, message = self._filesystem_pressure_state()
        if severity in ("critical", "warning") and "disk" not in {a["key"] for a in snap["active"]}:
            red = red or severity == "critical"
            broken.append(("🔴 " if severity == "critical" else "🟡 ")
                          + message.lstrip("🚨⚠️ "))
        try:  # 補寫被拒、移到 buffer/quarantine/ 的檔（資料不合法或亂碼；0 檔不顯示）
            quarantined = _quarantined_buffer_counts(config.LOCAL_DATA_DIR / "buffer" / "quarantine")
            if quarantined:
                detail = "、".join(f"{alerting.display_name(n)} {c}" for n, c in sorted(quarantined.items()))
                broken.append(f"🟡 補寫隔離 {sum(quarantined.values())} 檔（資料不合法、不再重試，30 天後自動刪）："
                              f"{_clip(detail, 60)}")
        except Exception as e:
            print(f"⚠️ 日報讀 buffer 隔離檔失敗: {e}")
        try:
            cmap = monitoring.load_cross_layer_map()
            s3_dates = monitoring.list_archive_dates_per_collector()
            for name, cfg in cmap.items():
                if not (cfg.get("enabled") and cfg.get("critical")):
                    continue
                if not any(p.get("expected_daily") for p in cfg.get("s3_prefixes", [])):
                    continue
                last, expected = s3_dates.get(name), _expected_archive_date(cfg, now)
                if last and last < expected:
                    days = (datetime.strptime(expected, "%Y-%m-%d") - datetime.strptime(last, "%Y-%m-%d")).days
                    if days >= 2:
                        red = red or days >= 3
                        broken.append(f"{'🔴' if days >= 3 else '🟡'} {monitoring.collector_display_name(name, cmap)}"
                                      f" 歸檔 {days} 天沒上 S3（最新 {last}）")
        except Exception as e:
            print(f"⚠️ 日報 S3 檢查失敗: {e}")

        try:
            stale, critical_dead, freshness_problems = self._stale_tables(now)
        except Exception as e:
            print(f"⚠️ 日報新鮮度檢查失敗: {e}")
            stale, critical_dead = [], False
            freshness_problems = [f"🟡 資料新鮮度檢查失敗（{_clip(e, 50)}）"]
        red = red or critical_dead
        broken += freshness_problems

        resolved = [f"• {_clip(r.get('text') or alerting.display_name(r['name']), 60)}（中斷 {r['duration']}）"
                    for r in snap["resolved"]]
        resolved += [f"• {_clip(ev['text'], 70)}" for ev in snap["events"]
                     if ev.get("level") == alerting.YELLOW]

        errors = snap["error_total_yesterday"]
        if broken:
            verdict = f"{'🔴' if red else '🟡'} 有 {len(broken)} 件要處理"
        elif stale:
            verdict = f"{'🔴' if red else '🟡'} {len(stale)} 張表停更"
        else:
            verdict = "✅ 一切正常"
            if errors:
                verdict += f"（收集器小錯誤 {errors} 次，都已自動恢復）"
        lines = [header, f"整體：{verdict}"]
        broken.sort(key=lambda b: not b.startswith("🔴"))  # 🔴 在前（同級維持持續時間長在前）
        if broken:
            lines += ["", f"🔧 現在還壞的（{len(broken)}）"]
            lines += [f"• {b}" for b in broken[:8]]
            if len(broken) > 8:
                lines.append(f"• …另 {len(broken) - 8} 件")
        if known:
            lines += ["", f"🗂 已知、不用處理（{len(known)}）"] + [f"• {k}" for k in known[:5]]
        if resolved:
            lines += ["", f"🟠 昨天壞過、已恢復（{len(resolved)}）"] + resolved[:5]
        if stale:
            lines += ["", "📉 資料停更前 5"]
            lines += [f"{i}. {_stale_line(label, code, age, iv)}"
                      for i, (label, code, age, iv) in enumerate(stale[:5], 1)]
            if len(stale) > 5:
                lines.append(f"…另 {len(stale) - 5} 張")
        problem = bool(broken or known or resolved or stale)
        if problem:
            lines.append("")
        lines.append(self._routine_line(snap, now))
        if problem and errors:
            lines.append(f"🔇 收集器小錯誤 {errors} 次（未達告警門檻、都自動恢復，不用處理）")
        if problem and detail_key:
            lines.append(f"詳細：S3 {detail_key}")
        return "\n".join(lines)


_BUFFER_FILE_RE = re.compile(r"^(?P<name>.+)_\d{8}_\d{6}\.json$")


def _quarantined_buffer_counts(qdir: Path) -> dict[str, int]:
    """buffer/quarantine/ 內各 collector 的檔數。檔名 <collector>_<YYYYmmdd>_<HHMMSS>.json，collector 名可含底線。"""
    counts: dict[str, int] = {}
    if not qdir.is_dir():
        return counts
    for f in qdir.glob("*.json"):
        m = _BUFFER_FILE_RE.match(f.name)
        name = m.group("name") if m else f.stem
        counts[name] = counts.get(name, 0) + 1
    return counts


def _point_at_or_before(points: list[dict], target: datetime) -> dict | None:
    """時間 ≤ target（容許 12 小時誤差）的最後一個資料點。"""
    cands = [p for p in points if p["Timestamp"] <= target + timedelta(hours=12)]
    return cands[-1] if cands else None


def _cost_trend_text(points: list[dict]) -> str:
    """S3 BucketSizeBytes 趨勢（points 依 Timestamp 排序，Maximum 為 bytes）。

    2026-11-16 起：
    - 週增／月增依時間戳找 7／30 天前的資料點（原本取第 -7 點，實際只隔 6 天；缺日時更偏）。
    - BucketSizeBytes 含舊版本（bucket 開了版本控制），標題寫明。
    - 紅燈門檻不變（月增 > 20%），但最大的單日跳升佔月增量一半以上、且扣掉後月增 ≤ 20% 時，
      視為一次性歸檔／搬移造成的跳升，降為 🟡 並列出跳升日期與量；否則一次性跳升會連紅一個月。
    """
    head = "\n💰 *成本趨勢* (StandardStorage，含舊版本)"
    if not points:
        return f"{head}\n  CloudWatch BucketSizeBytes 無資料"
    latest = points[-1]
    week = _point_at_or_before(points, latest["Timestamp"] - timedelta(days=7))
    if week is None:
        return f"{head}\n  CloudWatch BucketSizeBytes 資料 < 7 天 ({len(points)} 點)"
    month = _point_at_or_before(points, latest["Timestamp"] - timedelta(days=30)) or points[0]

    gb = 1024 ** 3
    latest_b, week_b, month_b = latest["Maximum"], week["Maximum"], month["Maximum"]
    wow = (latest_b - week_b) / week_b * 100 if week_b else 0
    mom = (latest_b - month_b) / month_b * 100 if month_b else 0
    month_days = (latest["Timestamp"] - month["Timestamp"]).days

    window = [p for p in points if p["Timestamp"] >= month["Timestamp"]]
    # 只計相鄰樣本間隔 ≤ 1 天的跳升；缺日造成的多日累積不是「單日跳升」
    jumps = [(b["Maximum"] - a["Maximum"], b["Timestamp"]) for a, b in zip(window, window[1:])
             if b["Timestamp"] - a["Timestamp"] <= timedelta(days=1)]
    max_jump, jump_at = max(jumps, key=lambda j: j[0], default=(0, None))
    mom_excl = (latest_b - month_b - max(max_jump, 0)) / month_b * 100 if month_b else 0

    growth = latest_b - month_b
    note = ""
    # 一次性：最大單日跳升佔整段月增量一半以上，且扣掉後 ≤ 20%（穩定成長剛過 20% 不算）
    if mom > 20 and mom_excl <= 20 and growth > 0 and max_jump >= 0.5 * growth:
        emoji = "🟡"
        note = (f"\n  ↳ 月增主要來自 {jump_at.strftime('%m-%d')} 單日 +{max_jump / gb:.2f} GB，"
                f"扣除後月增 {mom_excl:+.1f}%（疑一次性歸檔或搬移）")
    else:
        emoji = "🔴" if mom > 20 else ("🟡" if mom > 10 else "🟢")
    return (
        f"{head}\n"
        f"  {emoji} 目前 {latest_b / gb:.2f} GB | 週增 {wow:+.1f}% | 月增 {mom:+.1f}%（{month_days} 天）"
        f"{note}"
    )


def _event_driven_keys(tables: list[dict]) -> set[tuple[str, str]]:
    """realtime_tables 標 event_driven 的 (schema, table)。"""
    return {(t["schema"], t["table"]) for t in tables if t.get("event_driven")}


def _human_interval(minutes: int | None) -> str:
    """應更新頻率 → 「每 15 分鐘／每小時／每 2 小時／每天／每週／每月」。"""
    if not minutes:
        return "?"
    if minutes % 43200 == 0:
        n = minutes // 43200
        return "每月" if n == 1 else f"每 {n} 個月"
    if minutes % 10080 == 0:
        n = minutes // 10080
        return "每週" if n == 1 else f"每 {n} 週"
    if minutes % 1440 == 0:
        n = minutes // 1440
        return "每天" if n == 1 else f"每 {n} 天"
    if minutes % 60 == 0:
        n = minutes // 60
        return "每小時" if n == 1 else f"每 {n} 小時"
    return f"每 {minutes} 分鐘"


def _human_ago(minutes: int | None) -> str:
    """落後時間 → 「40 分鐘／5 小時／18 天」（不到 2 天用小時）。"""
    if minutes is None:
        return "?"
    if minutes < 60:
        return f"{minutes} 分鐘"
    if minutes < 1440 * 2:
        return f"{minutes // 60} 小時"
    return f"{minutes // 1440} 天"


def _stale_line(label: str, code: str, age: int | None, interval: int) -> str:
    """「日本熱中症指數（觀測） 18 天沒更新（平常每 2 小時）· env_jp_wbgt_observations」"""
    name = label or code
    tail = f" · {code}" if label else ""
    return f"{name} {_human_ago(age)}沒更新（平常{_human_interval(interval)}）{tail}"


def _clip(text: str, limit: int) -> str:
    text = " ".join(str(text or "").split())
    return text if len(text) <= limit else text[: limit - 1] + "…"
