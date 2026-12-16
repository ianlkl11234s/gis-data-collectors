"""
收集器基底類別

所有收集器都應繼承此類別。
"""

import gc
import time
from abc import ABC, abstractmethod
from datetime import datetime, timezone, timedelta
from typing import Optional

# 台灣時區（無 DST），確保 datetime 為 timezone-aware
# 避免 naive datetime 在 PostgreSQL UTC session 被誤判為 UTC（造成 +8h 偏移）
TAIPEI_TZ = timezone(timedelta(hours=8))

import config
from storage import get_storage
from utils import alerting
from utils.notify import notify_error, notify_success
from utils.redact import redact_secrets


# Supabase writer 單例（所有 collector 共用同一條連線）
_supabase_writer = None


def get_supabase_writer():
    """取得 SupabaseWriter 單例"""
    global _supabase_writer
    if _supabase_writer is None and config.SUPABASE_ENABLED and config.SUPABASE_DB_URL:
        try:
            from storage.supabase_writer import SupabaseWriter
            _supabase_writer = SupabaseWriter(config.SUPABASE_DB_URL)
            print("✓ Supabase writer 已初始化")
        except Exception as e:
            print(f"✗ Supabase writer 初始化失敗: {e}")
    return _supabase_writer


class BaseCollector(ABC):
    """收集器基底類別"""

    # 子類別必須覆寫
    name: str = "base"
    interval_minutes: int = 60
    # 非空時改用固定分鐘觸發（每小時 :MM），不套 jitter；用來避開 DB cron 尖峰。
    fixed_minutes: tuple[int, ...] = ()

    # 預期執行時間上限（秒），超過由 scheduler 層記 warning
    # 子類別可依實際情況調整（例如 foursquare_poi、satellite 可設更長）
    # 注意：這只是觀察指標，Python 無法強制中斷線程，實際保護靠各 HTTP 呼叫的 timeout
    COLLECT_TIMEOUT: int = 300

    # 條件式 gc.collect() 的門檻（秒）
    # 跑超過這個時間才觸發 GC，避免短任務頻繁觸發 stop-the-world GC
    GC_THRESHOLD_SEC: int = 30

    # opt-in：這輪沒有經 writer 回報心跳時（collect() 回傳不帶 'data'，例如沒有颱風的
    # no_active_storm；或沒有 transformer、不寫 DB 的 tra_static），由 base 在成功時補一則
    # 成功心跳（last_success_at、consecutive_errors=0、清掉舊 last_error），失敗時補失敗心跳。
    # 只能開給「抓取失敗一定 raise 或帶 _collector_error」的 collector：吞例外後照常 return
    # 的 collector 開了會把失敗記成成功（COL-ZERO-1）。預設關閉，既有 collector 行為不變。
    heartbeat_without_writer: bool = False

    def should_persist_local(self) -> bool:
        """Whether normalized collector output may be written to local storage."""
        return True

    def require_db_write(self) -> bool:
        """Whether a failed/missing DB write makes the collector run fail closed."""
        return False

    def __init__(self):
        self.storage = get_storage()
        self.supabase_writer = get_supabase_writer()
        self.last_run: Optional[datetime] = None
        self.last_success_at: Optional[datetime] = None
        self.run_count: int = 0
        self.error_count: int = 0
        self.consecutive_errors: int = 0
        # 日報 🟡 門檻依實際執行間隔（含 env 覆寫）分高頻／每日類；DB writer 失敗時也查得到
        alerting.register_collector(self.name, self.interval_minutes)

    @abstractmethod
    def collect(self) -> dict:
        """執行資料收集

        Returns:
            dict: 收集結果，包含 data 和統計資訊
        """
        pass

    def run(self) -> dict:
        """執行收集並儲存"""
        self.run_count += 1
        # 用 timezone-aware 台灣時間，確保寫入 Supabase 時能正確轉 UTC
        timestamp = datetime.now(TAIPEI_TZ)
        run_start = time.monotonic()

        print(f"\n[{self.name}] 開始收集 ({timestamp.strftime('%H:%M:%S')})")

        writer_reported = False
        collector_error_raised = False
        try:
            # 執行收集
            result = self.collect()

            # 儲存資料
            if 'data' in result:
                if self.should_persist_local():
                    filepath = self.storage.save(self.name, result, timestamp)
                    if filepath is None:
                        print(f"[{self.name}] ⏸ 磁碟嚴重，本機原始檔暫停寫入（DB 照寫）")
                    else:
                        print(f"[{self.name}] ✓ 已儲存: {filepath}")

                # 旁路寫入 Supabase（不影響本地儲存流程）
                if self.supabase_writer:
                    # write() 成功或失敗都會自己回報心跳；opt-in collector 只有在有 transformer 時才是
                    writer_reported = (not self.heartbeat_without_writer
                                       or self.name in getattr(self.supabase_writer, 'TRANSFORMERS', {}))
                    try:
                        db_written = self.supabase_writer.write(self.name, result, timestamp)
                        if self.require_db_write() and not db_written:
                            raise RuntimeError("required Supabase write failed")
                    except Exception as sb_err:
                        print(f"[{self.name}] ⚠ Supabase 寫入異常: {sb_err}")
                        # 亂碼防護拒絕屬資料完整性失敗，不得被當成成功（寫 0 列）
                        from storage.supabase_writer import MojibakeWriteRejected
                        if self.require_db_write() or isinstance(sb_err, MojibakeWriteRejected):
                            raise
                elif self.require_db_write():
                    raise RuntimeError("required Supabase writer is unavailable")

            # 少數完整快照 collector 需要先將「失敗 run」保存成可稽核 ledger，
            # 才交給既有錯誤統計／告警路徑。這個 opt-in signal 保持舊 collector
            # 回傳 dict 即視為成功的相容語意。
            collector_error = result.get('_collector_error')
            if collector_error:
                # writer 寫了幾筆時報的是成功心跳，要再覆寫成失敗：否則「寫了幾筆但同時帶錯誤」
                # 的輪次在 collector_status 仍顯示成功（COL-ZERO-2）。0 筆時 writer 已報過失敗，不重複。
                collector_error_raised = writer_reported and bool(result.get('data'))
                raise RuntimeError(str(collector_error))

            if self.heartbeat_without_writer and self.supabase_writer and not writer_reported:
                # _report_heartbeat 會先呼叫執行收據 report_collector_run（gis-platform mig 558），
                # 不存在時退回舊心跳。這條路徑沒經 writer，新增列數記未知；結果帶的
                # _source_date／_upstream_max_at／_parse 照樣送。
                from storage.run_receipt import run_info
                run = run_info(result)
                if run:
                    self.supabase_writer._report_heartbeat(self.name, True, 0, run=run)
                else:
                    self.supabase_writer._report_heartbeat(self.name, True, 0)

            # 統計
            stats = {
                'timestamp': timestamp.isoformat(),
                'run_count': self.run_count,
                **{k: v for k, v in result.items() if k not in ('data', 'raw_payload')}
            }

            self.last_run = timestamp
            self.last_success_at = timestamp
            self.consecutive_errors = 0  # 成功則重置連續錯誤
            # 停更告警用（記憶體，零 DB 讀取）。上游凍結（upstream_stale）的輪次沒有拿到新資料，
            # 不算成功：否則從沒寫入過的收集器（例如剛部署）會一直被當成健康，停更告警永遠不響。
            if not result.get('upstream_stale'):
                alerting.mark_success(self.name)
            # 清掉連續失敗紀錄（失敗與恢復都不發即時訊息；即時 🔴 只看太久沒新資料）
            notify_success(self.name, stats)

            return stats

        except Exception as e:
            self.error_count += 1
            self.consecutive_errors += 1
            # requests 例外訊息含完整 URL（可能帶 Authorization/api_key），先脫敏再 print／通知／寫心跳
            error_msg = redact_secrets(e)
            print(f"[{self.name}] ✗ 錯誤: {error_msg}")
            notify_error(self.name, error_msg, self.consecutive_errors,
                         interval_minutes=self.interval_minutes)
            # collect() 本身失敗時 writer 不會被呼叫，collector_status 原本完全不知道
            # （2026-10-21 news_events 連續失敗 4 天，表上仍是 consecutive_errors=0）。
            report_heartbeat = getattr(self.supabase_writer, '_report_heartbeat', None)
            if report_heartbeat and (not writer_reported or collector_error_raised):
                report_heartbeat(self.name, False, 0, error_msg[:500])

            return {
                'timestamp': timestamp.isoformat(),
                'error': error_msg,
                'error_count': self.error_count
            }

        finally:
            # 條件式 GC：只有跑超過 GC_THRESHOLD_SEC 的任務才觸發
            # 避免 1 分鐘頻率的小任務每次都 stop-the-world GC
            elapsed = time.monotonic() - run_start
            if elapsed > self.GC_THRESHOLD_SEC:
                gc.collect()

    def get_status(self) -> dict:
        """取得收集器狀態"""
        return {
            'name': self.name,
            'interval_minutes': self.interval_minutes,
            'run_count': self.run_count,
            'error_count': self.error_count,
            'consecutive_errors': self.consecutive_errors,
            'last_run': self.last_run.isoformat() if self.last_run else None,
            'last_success_at': self.last_success_at.isoformat() if self.last_success_at else None,
        }
