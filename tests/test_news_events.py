"""
news_events collector 的純函式單元測試（不打網路、不碰 DB）

涵蓋：
1. URL 正規化（tracking params / fragment / Google News redirect 解碼與 fallback）
2. 64-bit simhash（確定性、相似標題 hamming <= 3、不相似 > 3、signed 轉換）
3. TownshipGazetteer 白名單驗證（合法鄉鎮 / 降級 county-only / 全無效 / 台臺正規化）
"""

import base64
import json
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest
import requests

import config
import collectors.news_events as news_events
from collectors.news_events import (
    NewsAnnotationError,
    NewsEventsCollector,
    SIMHASH_DUP_THRESHOLD,
    TownshipGazetteer,
    clean_title,
    decode_google_news_url,
    hamming_distance,
    normalize_url,
    simhash64,
    to_signed_64,
    to_unsigned_64,
)


@pytest.fixture(autouse=True)
def _isolated_data_dir(monkeypatch, tmp_path):
    """collect() 會寫待標註暫存區；測試一律導到 tmp，不碰 repo data/。"""
    monkeypatch.setattr(config, 'LOCAL_DATA_DIR', tmp_path)


# ============================================================
# URL 正規化
# ============================================================

class TestNormalizeUrl:

    def test_strips_utm_params(self):
        url = "https://news.ltn.com.tw/news/society/breakingnews/123?utm_source=rss&utm_medium=feed"
        assert normalize_url(url) == "https://news.ltn.com.tw/news/society/breakingnews/123"

    def test_strips_fbclid_and_fragment(self):
        url = "https://www.ettoday.net/news/20260612/123.htm?fbclid=abc#top"
        assert normalize_url(url) == "https://www.ettoday.net/news/20260612/123.htm"

    def test_keeps_meaningful_query(self):
        url = "https://example.com/article?id=42&utm_campaign=x"
        assert normalize_url(url) == "https://example.com/article?id=42"

    def test_lowercases_host_and_strips_trailing_slash(self):
        assert normalize_url("https://News.CNA.com.tw/news/aSOC/202606120123.aspx/") == \
            "https://news.cna.com.tw/news/aSOC/202606120123.aspx"

    def test_empty_url(self):
        assert normalize_url("") == ""
        assert normalize_url(None) == ""

    def test_same_article_different_tracking_collapses(self):
        a = normalize_url("https://example.com/a/1?utm_source=fb&fbclid=x1")
        b = normalize_url("https://example.com/a/1?gclid=zzz")
        assert a == b


class TestGoogleNewsDecode:

    @staticmethod
    def _encode_old_format(real_url: str) -> str:
        """組出舊格式 Google News article id（解碼器的反向操作）"""
        payload = real_url.encode("utf-8")
        assert len(payload) < 0x80  # 測試 URL 保持單 byte 長度前綴
        raw = b"\x08\x13\x22" + bytes([len(payload)]) + payload + b"\xd2\x01\x00"
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

    def test_decodes_old_format(self):
        real = "https://udn.com/news/story/7320/123456"
        gn_url = f"https://news.google.com/rss/articles/{self._encode_old_format(real)}?oc=5"
        assert decode_google_news_url(gn_url) == real

    def test_normalize_url_resolves_old_format(self):
        real = "https://udn.com/news/story/7320/123456"
        gn_url = f"https://news.google.com/rss/articles/{self._encode_old_format(real)}?oc=5"
        assert normalize_url(gn_url) == real

    def test_new_format_returns_none(self):
        # 新格式（AU_yqL…）離線解不出 → None
        gn_url = "https://news.google.com/rss/articles/AU_yqLNotDecodableXXXX?oc=5"
        assert decode_google_news_url(gn_url) is None

    def test_new_format_fallback_to_google_url(self):
        # 解不出 → 用 articles/<id> 路徑當 url_norm（去 query），不 hard fail
        gn_url = "https://news.google.com/rss/articles/AU_yqLNotDecodableXXXX?oc=5&hl=zh-TW"
        norm = normalize_url(gn_url)
        assert norm == "https://news.google.com/rss/articles/AU_yqLNotDecodableXXXX"

    def test_non_google_url_returns_none(self):
        assert decode_google_news_url("https://example.com/articles/abc") is None

    def test_garbage_base64_returns_none(self):
        assert decode_google_news_url("https://news.google.com/rss/articles/!!!not-b64!!!") is None


# ============================================================
# Simhash
# ============================================================

class TestSimhash:

    def test_deterministic(self):
        t = clean_title("高雄市鼓山區民宅火警 消防局出動 30 人搶救")
        assert simhash64(t) == simhash64(t)

    def test_identical_titles_distance_zero(self):
        a = simhash64(clean_title("台南永康工廠大火 延燒 3 小時"))
        b = simhash64(clean_title("台南永康工廠大火 延燒 3 小時"))
        assert hamming_distance(a, b) == 0

    def test_cross_media_similar_titles_within_threshold(self):
        # 同一事件、不同媒體的小幅改寫（含媒體名尾巴），應視為重複
        a = simhash64(clean_title("高雄鼓山民宅火警 消防出動30人搶救 - 自由時報"))
        b = simhash64(clean_title("高雄鼓山民宅火警　消防出動30人搶救 ｜ ETtoday"))
        assert hamming_distance(a, b) <= SIMHASH_DUP_THRESHOLD

    def test_different_news_beyond_threshold(self):
        a = simhash64(clean_title("高雄市鼓山區民宅火警 消防局出動 30 人搶救"))
        b = simhash64(clean_title("立法院三讀通過交通安全修法 提高罰鍰上限"))
        assert hamming_distance(a, b) > SIMHASH_DUP_THRESHOLD

    def test_empty_text(self):
        assert simhash64("") == 0

    def test_clean_title_normalizes_tai_variant(self):
        assert clean_title("台南市") == clean_title("臺南市")

    def test_clean_title_strips_media_suffix(self):
        assert clean_title("某某新聞標題 - 中央社") == clean_title("某某新聞標題")


class TestSigned64:

    def test_roundtrip_high_bit(self):
        u = (1 << 63) | 12345  # 最高位為 1 → signed 為負
        s = to_signed_64(u)
        assert s < 0
        assert to_unsigned_64(s) == u

    def test_roundtrip_low_value(self):
        assert to_signed_64(42) == 42
        assert to_unsigned_64(42) == 42

    def test_within_pg_bigint_range(self):
        for u in (0, 1, (1 << 63) - 1, 1 << 63, (1 << 64) - 1):
            s = to_signed_64(u)
            assert -(1 << 63) <= s <= (1 << 63) - 1

    def test_simhash_output_fits_after_conversion(self):
        u = simhash64(clean_title("測試標題轉換為資料庫可存的整數"))
        s = to_signed_64(u)
        assert -(1 << 63) <= s <= (1 << 63) - 1


# ============================================================
# TownshipGazetteer 白名單驗證
# ============================================================

@pytest.fixture
def gazetteer():
    rows = [
        {'code': '63000050', 'name': '臺北市中正區'},
        {'code': '63000010', 'name': '臺北市松山區'},
        {'code': '64000110', 'name': '高雄市鼓山區'},
        {'code': '64000010', 'name': '高雄市鹽埕區'},
        {'code': '10014010', 'name': '臺東縣臺東市'},
    ]
    return TownshipGazetteer(rows)


class TestGazetteerValidate:

    def test_valid_township(self, gazetteer):
        out = gazetteer.validate('臺北市', '中正區')
        assert out == {
            'county': '臺北市', 'township': '中正區',
            'admin_code': '63000050', 'location_name': '臺北市中正區',
        }

    def test_tai_variant_normalized(self, gazetteer):
        out = gazetteer.validate('台北市', '中正區')
        assert out['admin_code'] == '63000050'
        assert out['county'] == '臺北市'

    def test_invalid_township_downgrades_to_county(self, gazetteer):
        out = gazetteer.validate('臺北市', '不存在區')
        assert out['county'] == '臺北市'
        assert out['township'] is None
        assert out['admin_code'] == '63000'  # 5 碼縣市代碼
        assert out['location_name'] == '臺北市'

    def test_township_belongs_to_other_county_downgrades(self, gazetteer):
        # 鼓山區屬高雄，配臺北市 → 降級 county-only（不可錯掛代碼）
        out = gazetteer.validate('臺北市', '鼓山區')
        assert out['admin_code'] == '63000'
        assert out['township'] is None

    def test_county_only(self, gazetteer):
        out = gazetteer.validate('高雄市', None)
        assert out['county'] == '高雄市'
        assert out['admin_code'] == '64000'
        assert out['location_name'] == '高雄市'

    def test_invalid_county_all_null(self, gazetteer):
        out = gazetteer.validate('東京都', '新宿區')
        assert out == {
            'county': None, 'township': None,
            'admin_code': None, 'location_name': None,
        }

    def test_none_inputs(self, gazetteer):
        out = gazetteer.validate(None, None)
        assert out['admin_code'] is None

    def test_empty_gazetteer(self):
        gaz = TownshipGazetteer([])
        assert gaz.is_empty()
        out = gaz.validate('臺北市', '中正區')
        assert out['admin_code'] is None

    def test_prompt_lines_format(self, gazetteer):
        lines = gazetteer.prompt_lines()
        assert '63000050 臺北市 中正區' in lines
        assert len(lines) == 5


# ============================================================
# LLM annotation fail-closed
# ============================================================

@pytest.fixture
def annotation_items():
    return [
        {'title': '臺北市中正區火警', 'summary': '測試摘要一'},
        {'title': '高雄市鼓山區事故', 'summary': '測試摘要二'},
    ]


def _annotation(idx=0):
    return {
        'idx': idx,
        'county': '臺北市',
        'township': '中正區',
        'category': 'accident',
        'summary': '火警摘要',
        'confidence': 0.9,
        'gis_relevance': 3,
        'severity': 2,
        'is_event': True,
    }


def _usage():
    return {'input': 1, 'output': 1, 'cached': 0}


class TestAnnotationFailClosed:

    def test_all_batches_failing_raises_without_defaults(self, monkeypatch, gazetteer, annotation_items):
        collector = NewsEventsCollector.__new__(NewsEventsCollector)
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 2)
        collector._llm_extract_batch = Mock(side_effect=RuntimeError('provider unavailable'))

        with pytest.raises(NewsAnnotationError, match='batch failed'):
            collector._annotate_items(annotation_items, gazetteer)

        assert 'category' not in annotation_items[0]

    def test_partial_batch_failure_skips_only_that_batch(self, monkeypatch, gazetteer, annotation_items):
        collector = NewsEventsCollector.__new__(NewsEventsCollector)
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 1)
        monkeypatch.setattr(news_events, 'LLM_BATCH_SLEEP', 0)
        collector._llm_extract_batch = Mock(side_effect=[({0: _annotation()}, _usage()), RuntimeError('timeout')])

        usage = collector._annotate_items(annotation_items, gazetteer)

        assert collector._llm_extract_batch.call_count == 2
        assert usage['batches'] == 1 and usage['failed_batches'] == 1 and usage['skipped_items'] == 1
        assert usage['failure_causes'] == ['RuntimeError']
        assert annotation_items[0][news_events.ANNOTATED_KEY] is True
        assert news_events.ANNOTATED_KEY not in annotation_items[1]
        assert 'category' not in annotation_items[1]

    def test_missing_response_index_raises(self, monkeypatch, gazetteer, annotation_items):
        collector = NewsEventsCollector.__new__(NewsEventsCollector)
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 2)
        collector._llm_extract_batch = Mock(return_value=({0: _annotation()}, _usage()))

        with pytest.raises(NewsAnnotationError, match='batch incomplete'):
            collector._annotate_items(annotation_items, gazetteer)

        assert 'category' not in annotation_items[0]

    def test_invalid_batch_is_skipped_atomically_while_other_batches_write(self, monkeypatch, gazetteer):
        items = [{'title': f'新聞{i}', 'summary': ''} for i in range(4)]
        collector = NewsEventsCollector.__new__(NewsEventsCollector)
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 2)
        monkeypatch.setattr(news_events, 'LLM_BATCH_SLEEP', 0)
        bad = dict(_annotation(1), category='bogus')
        collector._llm_extract_batch = Mock(side_effect=[
            ({0: _annotation(0), 1: bad}, _usage()),
            ({0: _annotation(0), 1: _annotation(1)}, _usage()),
        ])

        usage = collector._annotate_items(items, gazetteer)

        # 壞的那批整批不寫（連同欄位合法的第 0 則），另一批照寫
        assert [news_events.ANNOTATED_KEY in it for it in items] == [False, False, True, True]
        assert 'category' not in items[0]
        assert usage['failed_batches'] == 1 and usage['skipped_items'] == 2
        assert 'invalid' in usage['failure_causes'][0]

    @pytest.mark.parametrize('mutate', [
        lambda a: a.pop('category'),
        lambda a: a.update(category='bogus'),
        lambda a: a.update(is_event='true'),
        lambda a: a.pop('is_event'),
        lambda a: a.update(gis_relevance=True),
        lambda a: a.update(severity=False),
        lambda a: a.update(gis_relevance=4),
        lambda a: a.update(severity=-1),
        lambda a: a.update(severity='2'),
        lambda a: a.pop('county'),
        lambda a: a.pop('township'),
    ])
    def test_invalid_annotation_object_raises(self, monkeypatch, gazetteer, annotation_items, mutate):
        collector = NewsEventsCollector.__new__(NewsEventsCollector)
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 2)
        bad = _annotation(1)
        mutate(bad)
        collector._llm_extract_batch = Mock(return_value=({0: _annotation(0), 1: bad}, _usage()))

        with pytest.raises(NewsAnnotationError, match='invalid'):
            collector._annotate_items(annotation_items, gazetteer)

        assert 'category' not in annotation_items[0]

    def test_bare_idx_object_raises(self, monkeypatch, gazetteer, annotation_items):
        collector = NewsEventsCollector.__new__(NewsEventsCollector)
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 2)
        collector._llm_extract_batch = Mock(return_value=({0: _annotation(0), 1: {'idx': 1}}, _usage()))

        with pytest.raises(NewsAnnotationError):
            collector._annotate_items(annotation_items, gazetteer)

    def test_null_county_township_keys_present_is_accepted(self, monkeypatch, gazetteer, annotation_items):
        collector = NewsEventsCollector.__new__(NewsEventsCollector)
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 2)
        no_loc = dict(_annotation(1), county=None, township=None, confidence=None)
        collector._llm_extract_batch = Mock(return_value=({0: _annotation(0), 1: no_loc}, _usage()))

        collector._annotate_items(annotation_items, gazetteer)

        assert annotation_items[1]['confidence'] == 0.0
        assert annotation_items[0]['gis_relevance'] == 3
        assert annotation_items[0]['is_event'] is True

    def test_duplicate_idx_raises(self, monkeypatch, gazetteer):
        collector = TestLlmProviders._collector()
        response = Mock()
        response.json.return_value = {
            'choices': [{'message': {'content': json.dumps([_annotation(0), _annotation(0)])}}],
        }
        collector._session.post.return_value = response
        monkeypatch.setattr(config, 'NEWS_EVENTS_LLM_PROVIDER', 'openrouter')
        monkeypatch.setattr(config, 'OPENROUTER_API_KEY', 'k')

        with pytest.raises(NewsAnnotationError, match='duplicate'):
            collector._llm_extract_batch(
                [{'title': 't', 'summary': 's'}, {'title': 't2', 'summary': 's2'}], gazetteer
            )

    def test_dry_run_remains_offline_without_annotation(self, monkeypatch, annotation_items):
        collector = NewsEventsCollector.__new__(NewsEventsCollector)
        collector.dry_run = True
        collector._fetch_all_feeds = Mock(return_value=(annotation_items, 1, 0))
        collector._dedup = Mock(return_value=(annotation_items, {'dup_url': 0, 'dup_simhash': 0}))
        collector._load_gazetteer = Mock(return_value=TownshipGazetteer([]))
        collector._annotate_items = Mock(side_effect=AssertionError('dry-run must not call LLM'))
        for index, item in enumerate(annotation_items):
            item.update({
                'source': 'test',
                'url': f'https://example.test/{index}',
                'url_norm': f'https://example.test/{index}',
                'published_ts': '2026-09-28T00:00:00+08:00',
                'title_simhash': index,
            })

        result = collector.collect()

        assert 'data' not in result
        assert len(result['dry_run_preview']) == 2
        assert result['dry_run_preview'][0]['category'] == 'other'
        collector._annotate_items.assert_not_called()

    def test_collect_writes_only_annotated_items(self, monkeypatch, gazetteer, annotation_items):
        collector = NewsEventsCollector.__new__(NewsEventsCollector)
        collector.dry_run = False
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 1)
        monkeypatch.setattr(news_events, 'LLM_BATCH_SLEEP', 0)
        monkeypatch.setattr(config, 'NEWS_EVENTS_LLM_PROVIDER', 'openrouter')
        for index, item in enumerate(annotation_items):
            item.update({
                'source': 'test',
                'url': f'https://example.test/{index}',
                'url_norm': f'https://example.test/{index}',
                'published_ts': '2026-10-21T00:00:00+08:00',
                'title_simhash': index,
            })
        collector._fetch_all_feeds = Mock(return_value=(annotation_items, 1, 0))
        collector._dedup = Mock(return_value=(annotation_items, {'dup_url': 0, 'dup_simhash': 0}))
        collector._load_gazetteer = Mock(return_value=gazetteer)
        collector._validate_llm_config = Mock(return_value='openrouter')
        collector._llm_extract_batch = Mock(side_effect=[({0: _annotation()}, _usage()), RuntimeError('timeout')])

        result = collector.collect()

        assert [r['url'] for r in result['data']] == ['https://example.test/0']
        assert result['llm_failed_batches'] == 1 and result['llm_skipped_items'] == 1
        assert '_annotated' not in result['data'][0]


class TestLlmProviders:

    @staticmethod
    def _collector():
        collector = NewsEventsCollector.__new__(NewsEventsCollector)
        collector._system_prompt = None
        collector._llm_client = None
        collector._session = Mock()
        return collector

    def test_openrouter_success_uses_existing_json_contract(self, monkeypatch, gazetteer):
        collector = self._collector()
        response = Mock()
        response.json.return_value = {
            'choices': [{'message': {'content': json.dumps([_annotation()])}}],
            'usage': {'prompt_tokens': 11, 'completion_tokens': 7},
        }
        collector._session.post.return_value = response
        monkeypatch.setattr(config, 'NEWS_EVENTS_LLM_PROVIDER', 'openrouter')
        monkeypatch.setattr(config, 'OPENROUTER_API_KEY', 'test-openrouter-key')
        monkeypatch.setattr(config, 'NEWS_EVENTS_OPENROUTER_MODEL', 'qwen/qwen3.7-flash')
        monkeypatch.setattr(config, 'NEWS_EVENTS_OPENROUTER_TIMEOUT', 23)
        monkeypatch.setattr(config, 'NEWS_EVENTS_OPENROUTER_MAX_TOKENS', 2048)
        monkeypatch.setattr(config, 'NEWS_EVENTS_OPENROUTER_REASONING_ENABLED', False)

        annotations, usage = collector._llm_extract_batch(
            [{'title': '測試標題', 'summary': '測試摘要'}], gazetteer
        )

        assert annotations == {0: _annotation()}
        assert usage == {'input': 11, 'output': 7, 'cached': 0}
        response.raise_for_status.assert_called_once()
        _, kwargs = collector._session.post.call_args
        assert kwargs['json']['model'] == 'qwen/qwen3.7-flash'
        assert kwargs['json']['max_tokens'] == 2048
        assert kwargs['json']['reasoning'] == {'enabled': False}
        assert kwargs['json']['messages'][0]['role'] == 'system'
        assert kwargs['timeout'] == 23

    def test_openrouter_http_failure_propagates_to_fail_closed_gate(self, monkeypatch, gazetteer):
        collector = self._collector()
        response = Mock()
        response.raise_for_status.side_effect = requests.HTTPError('401')
        collector._session.post.return_value = response
        monkeypatch.setattr(config, 'NEWS_EVENTS_LLM_PROVIDER', 'openrouter')
        monkeypatch.setattr(config, 'OPENROUTER_API_KEY', 'test-openrouter-key')

        with pytest.raises(NewsAnnotationError, match='refusing to write this run') as exc:
            collector._annotate_items([{'title': '測試', 'summary': ''}], gazetteer)

        # 原因只帶例外類別（狀態碼存在時也帶），不帶例外內文與金鑰
        assert 'HTTPError' in str(exc.value)
        assert 'test-openrouter-key' not in str(exc.value)

    @staticmethod
    def _http_error(status):
        err = requests.HTTPError(str(status))
        err.response = SimpleNamespace(status_code=status)
        return err

    @staticmethod
    def _ok_response():
        response = Mock()
        response.json.return_value = {'choices': [{'message': {'content': json.dumps([_annotation()])}}]}
        return response

    def _run_openrouter(self, monkeypatch, gazetteer, side_effects):
        collector = self._collector()
        collector._session.post.side_effect = side_effects
        monkeypatch.setattr(config, 'NEWS_EVENTS_LLM_PROVIDER', 'openrouter')
        monkeypatch.setattr(config, 'OPENROUTER_API_KEY', 'test-openrouter-key')
        sleeps = []
        monkeypatch.setattr(news_events.time, 'sleep', sleeps.append)
        return collector, sleeps

    @pytest.mark.parametrize('failure', [
        'http429', 'http503', requests.ConnectionError('reset'), requests.ReadTimeout('slow'),
    ])
    def test_openrouter_transient_failure_is_retried(self, monkeypatch, gazetteer, failure):
        if failure == 'http429':
            bad = Mock(); bad.raise_for_status.side_effect = self._http_error(429)
        elif failure == 'http503':
            bad = Mock(); bad.raise_for_status.side_effect = self._http_error(503)
        else:
            bad = failure
        collector, sleeps = self._run_openrouter(
            monkeypatch, gazetteer, [bad, bad, self._ok_response()]
        )

        annotations, _ = collector._llm_extract_batch([{'title': 't', 'summary': 's'}], gazetteer)

        assert annotations == {0: _annotation()}
        assert collector._session.post.call_count == 3
        assert sleeps == list(news_events.OPENROUTER_RETRY_DELAYS)

    def test_openrouter_gives_up_after_two_retries(self, monkeypatch, gazetteer):
        bad = Mock(); bad.raise_for_status.side_effect = self._http_error(500)
        collector, sleeps = self._run_openrouter(monkeypatch, gazetteer, [bad, bad, bad, bad])

        with pytest.raises(requests.HTTPError):
            collector._llm_extract_batch([{'title': 't', 'summary': 's'}], gazetteer)

        assert collector._session.post.call_count == 3

    @pytest.mark.parametrize('status', [400, 401, 402, 404])
    def test_openrouter_other_4xx_is_not_retried(self, monkeypatch, gazetteer, status):
        bad = Mock(); bad.raise_for_status.side_effect = self._http_error(status)
        collector, sleeps = self._run_openrouter(monkeypatch, gazetteer, [bad, self._ok_response()])

        with pytest.raises(requests.HTTPError):
            collector._llm_extract_batch([{'title': 't', 'summary': 's'}], gazetteer)

        assert collector._session.post.call_count == 1
        assert sleeps == []

    def test_openrouter_malformed_response_is_rejected(self, monkeypatch, gazetteer):
        collector = self._collector()
        response = Mock()
        response.json.return_value = {'choices': [{'message': {'content': 'not-json'}}]}
        collector._session.post.return_value = response
        monkeypatch.setattr(config, 'NEWS_EVENTS_LLM_PROVIDER', 'openrouter')
        monkeypatch.setattr(config, 'OPENROUTER_API_KEY', 'test-openrouter-key')

        with pytest.raises(json.JSONDecodeError):
            collector._llm_extract_batch([{'title': '測試', 'summary': ''}], gazetteer)

    def test_openrouter_missing_key_is_rejected_before_annotation(self, monkeypatch):
        collector = self._collector()
        monkeypatch.setattr(config, 'NEWS_EVENTS_LLM_PROVIDER', 'openrouter')
        monkeypatch.setattr(config, 'OPENROUTER_API_KEY', '')

        with pytest.raises(NewsAnnotationError, match='OPENROUTER_API_KEY unavailable'):
            collector._validate_llm_config()

    def test_default_provider_is_openrouter(self, monkeypatch):
        """SEC-16：Gemini 金鑰 2026-12-14 失效，未設定 provider 時不可退回 gemini。"""
        collector = self._collector()
        monkeypatch.delattr(config, 'NEWS_EVENTS_LLM_PROVIDER', raising=False)
        assert collector._llm_provider() == 'openrouter'
        src = open(config.__file__, encoding='utf-8').read()
        assert "os.getenv('NEWS_EVENTS_LLM_PROVIDER', 'openrouter')" in src

    def test_gemini_path_still_works_when_selected(self, monkeypatch, gazetteer):
        collector = self._collector()
        response = Mock()
        response.text = json.dumps([_annotation()])
        response.usage_metadata = SimpleNamespace(
            prompt_token_count=13, candidates_token_count=5, cached_content_token_count=2
        )
        client = Mock()
        client.models.generate_content.return_value = response
        collector._llm_client = client
        fake_module = ModuleType('google.genai')
        fake_module.types = SimpleNamespace(GenerateContentConfig=lambda **kwargs: kwargs)
        monkeypatch.setitem(sys.modules, 'google.genai', fake_module)
        monkeypatch.setattr(config, 'NEWS_EVENTS_LLM_PROVIDER', 'gemini')
        monkeypatch.setattr(config, 'GEMINI_MODEL', 'gemini-regression-model')

        annotations, usage = collector._llm_extract_batch(
            [{'title': '測試標題', 'summary': '測試摘要'}], gazetteer
        )

        assert annotations == {0: _annotation()}
        assert usage == {'input': 13, 'output': 5, 'cached': 2}
        assert client.models.generate_content.call_args.kwargs['model'] == 'gemini-regression-model'


class TestAnnotationLocationTypes:

    @pytest.mark.parametrize('field,value', [
        ('county', []), ('county', {}), ('county', 0), ('township', []), ('township', 5),
    ])
    def test_non_string_location_rejected(self, field, value):
        ann = _annotation()
        ann[field] = value
        with pytest.raises(NewsAnnotationError):
            NewsEventsCollector._validate_annotation(ann)

    def test_string_or_none_location_accepted(self):
        ann = _annotation()
        ann['county'] = None
        ann['township'] = ''
        NewsEventsCollector._validate_annotation(ann)


# ============================================================
# 待標註暫存區（LLM 失效時不丟新聞）
# ============================================================

import collectors.base as collectors_base
from datetime import datetime, timedelta


@pytest.fixture
def pending_env(monkeypatch, tmp_path, gazetteer):
    monkeypatch.setattr(config, 'LOCAL_DATA_DIR', tmp_path)
    monkeypatch.setattr(config, 'NEWS_EVENTS_PENDING_MAX_ITEMS', 5000)
    monkeypatch.setattr(config, 'NEWS_EVENTS_PENDING_MAX_DAYS', 3)
    monkeypatch.setattr(config, 'NEWS_EVENTS_PENDING_REPLAY_MAX', 300)
    monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 1)
    monkeypatch.setattr(news_events, 'LLM_BATCH_SLEEP', 0)
    for fn in ('notify_error', 'notify_success'):
        monkeypatch.setattr(collectors_base, fn, lambda *a, **k: None)

    def make(feed_items, writer_ok=True):
        c = NewsEventsCollector.__new__(NewsEventsCollector)
        c.dry_run = False
        c.run_count = c.error_count = c.consecutive_errors = 0
        c.last_run = c.last_success_at = None
        c.storage = Mock()
        c.storage.save.return_value = None
        c.supabase_writer = Mock()
        c.supabase_writer.write.return_value = writer_ok
        c._fetch_all_feeds = Mock(return_value=(feed_items, 1, 0))
        c._fetch_recent_keys = Mock(return_value=(set(), []))
        c._load_gazetteer = Mock(return_value=gazetteer)
        c._validate_llm_config = Mock(return_value='openrouter')
        c.written = []

        def _collect_and_capture(orig=c.collect):
            out = orig()
            c.written.extend(out.get('data', []))
            return out
        c.collect = _collect_and_capture
        return c

    return make


def _feed(n, prefix='a'):
    return [{
        'source': 'test', 'url': f'https://example.test/{prefix}{i}',
        'title': f'{prefix} 新聞標題 {i} ' + '甲乙丙丁戊己庚辛壬癸'[i % 10] * (i + 3),
        'summary': '摘要', 'published_ts': '2026-11-08T00:00:00+08:00', 'county_hint': None,
    } for i in range(n)]


def _pending_lines(tmp_path):
    p = tmp_path / 'news_events' / 'pending.jsonl'
    return [json.loads(l) for l in p.read_text(encoding='utf-8').splitlines()] if p.exists() else []


class TestPendingSpool:

    def test_llm_failure_spools_and_writes_nothing(self, pending_env, tmp_path):
        c = pending_env(_feed(2))
        c._validate_llm_config = Mock(side_effect=NewsAnnotationError('OPENROUTER_API_KEY unavailable'))

        stats = c.run()

        assert 'error' in stats and c.written == []
        rows = _pending_lines(tmp_path)
        assert [r['url'] for r in rows] == ['https://example.test/a0', 'https://example.test/a1']
        assert all('_pending_since' in r and 'category' not in r for r in rows)

    def test_next_round_backfills_pending_then_clears(self, pending_env, tmp_path):
        failing = pending_env(_feed(2))
        failing._llm_extract_batch = Mock(side_effect=RuntimeError('401'))
        assert 'error' in failing.run()
        assert len(_pending_lines(tmp_path)) == 2

        # 下一輪：舊的兩則已從 feed 消失，只剩一則新的；LLM 恢復
        ok = pending_env(_feed(1, prefix='b'))
        ok._llm_extract_batch = Mock(side_effect=lambda batch, gaz: ({0: _annotation()}, _usage()))
        stats = ok.run()

        assert 'error' not in stats
        assert [r['url'] for r in ok.written] == [
            'https://example.test/a0', 'https://example.test/a1', 'https://example.test/b0',
        ]
        assert all('_pending_since' not in r for r in ok.written)
        assert _pending_lines(tmp_path) == []

    def test_partial_failure_keeps_only_unannotated(self, pending_env, tmp_path):
        c = pending_env(_feed(2))
        c._llm_extract_batch = Mock(side_effect=[({0: _annotation()}, _usage()), RuntimeError('timeout')])

        stats = c.run()

        assert 'error' not in stats
        assert [r['url'] for r in c.written] == ['https://example.test/a0']
        assert [r['url'] for r in _pending_lines(tmp_path)] == ['https://example.test/a1']

    def test_db_write_failure_keeps_annotated_in_pending(self, pending_env, tmp_path, monkeypatch):
        c = pending_env(_feed(1))
        c._llm_extract_batch = Mock(return_value=({0: _annotation()}, _usage()))
        c.supabase_writer = Mock()
        c.supabase_writer.write.return_value = False
        monkeypatch.setattr(NewsEventsCollector, 'require_db_write', lambda self: True)

        stats = c.run()

        assert 'error' in stats
        assert [r['url'] for r in _pending_lines(tmp_path)] == ['https://example.test/a0']

    def test_expired_and_cap(self, pending_env, tmp_path, monkeypatch):
        c = pending_env([])
        now = datetime.now(news_events.TAIPEI_TZ)
        old = dict(_feed(1, 'old')[0], _pending_since=(now - timedelta(days=4)).isoformat())
        new = dict(_feed(1, 'new')[0], _pending_since=(now - timedelta(hours=1)).isoformat())
        c._save_pending([old, new], now)
        assert [r['url'] for r in c._load_pending(now)] == ['https://example.test/new0']

        monkeypatch.setattr(config, 'NEWS_EVENTS_PENDING_MAX_ITEMS', 2)
        items = [dict(it, _pending_since=(now - timedelta(minutes=i)).isoformat())
                 for i, it in enumerate(_feed(3))]
        assert c._save_pending(items, now) == 2
        assert sorted(r['url'] for r in _pending_lines(tmp_path)) == [
            'https://example.test/a0', 'https://example.test/a1',
        ]

    def test_replay_cap_carries_rest(self, pending_env, tmp_path, monkeypatch):
        failing = pending_env(_feed(3))
        failing._validate_llm_config = Mock(side_effect=NewsAnnotationError('no key'))
        failing.run()
        monkeypatch.setattr(config, 'NEWS_EVENTS_PENDING_REPLAY_MAX', 2)

        ok = pending_env([])
        ok._llm_extract_batch = Mock(side_effect=lambda batch, gaz: ({0: _annotation()}, _usage()))
        assert 'error' not in ok.run()

        assert len(ok.written) == 2
        assert len(_pending_lines(tmp_path)) == 1

    def test_missing_writer_keeps_annotated_in_pending(self, pending_env, tmp_path):
        """沒有 writer（或寫入失敗）不可當成功、把已標註的移出暫存區（review F030）。"""
        c = pending_env(_feed(1))
        c._llm_extract_batch = Mock(return_value=({0: _annotation()}, _usage()))
        c.supabase_writer = None

        stats = c.run()

        assert 'error' in stats
        assert [r['url'] for r in _pending_lines(tmp_path)] == ['https://example.test/a0']

    def test_carry_item_back_in_feed_is_not_fresh(self, pending_env, tmp_path, monkeypatch):
        """暫存區沒輪到的項目又出現在 RSS：不當新的標註，保留原 _pending_since（review F031）。"""
        failing = pending_env(_feed(3))
        failing._validate_llm_config = Mock(side_effect=NewsAnnotationError('no key'))
        failing.run()
        before = {r['url']: r['_pending_since'] for r in _pending_lines(tmp_path)}
        monkeypatch.setattr(config, 'NEWS_EVENTS_PENDING_REPLAY_MAX', 1)

        ok = pending_env(_feed(3))  # 三則都還在 feed 上
        ok._llm_extract_batch = Mock(side_effect=lambda batch, gaz: ({0: _annotation()}, _usage()))
        assert 'error' not in ok.run()

        assert len(ok.written) == 1
        after = {r['url']: r['_pending_since'] for r in _pending_lines(tmp_path)}
        assert len(after) == 2 and all(after[u] == before[u] for u in after)

    def test_dry_run_ignores_pending(self, pending_env, tmp_path):
        c = pending_env(_feed(1))
        c.dry_run = True
        c.collect()
        assert not (tmp_path / 'news_events' / 'pending.jsonl').exists()


def _inspection_error():
    """OpenRouter 轉回阿里雲內容審查的實際格式（2026-12-14 實打）。"""
    err = requests.HTTPError('403')
    err.response = SimpleNamespace(status_code=403, json=lambda: {'error': {
        'code': 403, 'message': 'Upstream error from Alibaba: Output data may contain inappropriate content.',
        'metadata': {'provider_name': 'Alibaba', 'provider_error_code': 'data_inspection_failed'},
    }})
    return err


class TestContentRejectionSplit:
    """一則被內容審查擋下時，不能拖住同批其他則。"""

    @staticmethod
    def _llm(blocked, calls, exc_factory=_inspection_error):
        def call(batch, _gaz, model=None):
            calls.append([it['url'] for it in batch])
            if any(it['url'].endswith(blocked) for it in batch):
                raise exc_factory()
            return {i: _annotation(i) for i in range(len(batch))}, _usage()
        return Mock(side_effect=call)

    @pytest.mark.parametrize('exc_factory', [
        _inspection_error, lambda: json.JSONDecodeError('Unterminated string', '{', 1),
    ])
    def test_only_blocked_item_is_held_back(self, pending_env, tmp_path, monkeypatch, exc_factory):
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 15)
        c = pending_env(_feed(8))
        calls = []
        c._llm_extract_batch = self._llm('/a5', calls, exc_factory)

        stats = c.run()

        assert 'error' not in stats
        assert sorted(r['url'][-2:] for r in c.written) == ['a0', 'a1', 'a2', 'a3', 'a4', 'a6', 'a7']
        rows = _pending_lines(tmp_path)
        assert [(r['url'][-2:], r['_solo_failures']) for r in rows] == [('a5', 1)]

    def test_blocked_item_is_sent_alone_then_parked(self, pending_env, tmp_path, monkeypatch):
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 15)
        # 測「沒有備援模型」時的停放；備援模型見 TestContentRejectionFallback（預設 provider 改 openrouter，SEC-16）
        monkeypatch.setattr(config, 'NEWS_EVENTS_OPENROUTER_FALLBACK_MODEL', '', raising=False)
        per_round = []
        for n in range(5):
            # RSS 一直掛著被擋的那一則，另外每輪都有新的一則
            c = pending_env(_feed(1, prefix='x') + _feed(1, prefix=f'n{n}'))
            calls = []
            c._llm_extract_batch = self._llm('/x0', calls)
            stats = c.run()
            assert 'error' not in stats
            assert [r['url'][-3:] for r in c.written] == [f'n{n}0']
            per_round.append(calls)

        blocked = [any(u.endswith('/x0') for call in calls for u in call) for calls in per_round]
        assert blocked == [True, True, True, False, False]
        assert all(len(call) == 1 for call in per_round[1])  # 第二輪起單獨送，不再拖累同批
        assert [r['_solo_failures'] for r in _pending_lines(tmp_path)] == [3]

    def test_round_with_only_a_blocked_item_is_not_an_error(self, pending_env):
        c = pending_env(_feed(1))
        c._llm_extract_batch = self._llm('/a0', [])
        assert 'error' not in c.run()
        assert c.written == []

    @pytest.mark.parametrize('exc_factory', [
        lambda: TestOpenRouter403._plain_403(), lambda: requests.ReadTimeout('slow'),
        lambda: RuntimeError('boom'),
    ])
    def test_non_content_failure_is_not_split(self, gazetteer, monkeypatch, exc_factory):
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 15)
        collector = NewsEventsCollector.__new__(NewsEventsCollector)
        items = _feed(4)
        collector._llm_extract_batch = Mock(side_effect=exc_factory())
        with pytest.raises(NewsAnnotationError, match='batch failed'):
            collector._annotate_items(items, gazetteer)
        assert collector._llm_extract_batch.call_count == 1
        assert all(news_events.SOLO_FAILURES_KEY not in it for it in items)

    def test_split_calls_are_bounded(self, gazetteer, monkeypatch):
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 15)
        monkeypatch.setattr(news_events, 'LLM_BATCH_SLEEP', 0)
        monkeypatch.setattr(news_events, 'LLM_SPLIT_CALLS_MAX', 10)
        monkeypatch.setattr(config, 'NEWS_EVENTS_OPENROUTER_FALLBACK_MODEL', '', raising=False)
        collector = NewsEventsCollector.__new__(NewsEventsCollector)
        collector._llm_extract_batch = Mock(side_effect=lambda b, g: (_ for _ in ()).throw(_inspection_error()))
        with pytest.raises(NewsAnnotationError):
            collector._annotate_items(_feed(30), gazetteer)
        assert collector._llm_extract_batch.call_count <= 2 + 10

    def test_single_object_response_is_accepted(self):
        assert NewsEventsCollector._parse_llm_json(json.dumps(_annotation())) == [_annotation()]
        assert NewsEventsCollector._parse_llm_json(json.dumps({'results': [_annotation()]})) == [_annotation()]


class TestOpenRouter403:

    @staticmethod
    def _plain_403():
        err = requests.HTTPError('403')
        err.response = SimpleNamespace(status_code=403, json=lambda: {'error': {'code': 403, 'message': 'Key limit exceeded'}})
        return err

    def test_key_problem_is_not_content_failure(self):
        assert news_events._is_content_failure(self._plain_403()) is False
        assert news_events._is_content_failure(_inspection_error()) is True


class TestContentRejectionFallback:
    """單則被內容審查擋下時改送備援模型（只在走 OpenRouter 時）。"""

    @pytest.fixture(autouse=True)
    def _openrouter(self, monkeypatch):
        monkeypatch.setattr(config, 'NEWS_EVENTS_LLM_PROVIDER', 'openrouter')
        monkeypatch.setattr(config, 'NEWS_EVENTS_OPENROUTER_FALLBACK_MODEL', 'google/test')

    @staticmethod
    def _llm(calls, fallback_exc=None):
        def call(batch, _gaz, model=None):
            calls.append((len(batch), model))
            if model and fallback_exc:
                raise fallback_exc
            if not model and any(it['url'].endswith('/a5') for it in batch):
                raise _inspection_error()
            return {i: _annotation(i) for i in range(len(batch))}, _usage()
        return Mock(side_effect=call)

    def test_blocked_item_is_annotated_by_fallback(self, pending_env, tmp_path, monkeypatch):
        monkeypatch.setattr(news_events, 'LLM_BATCH_SIZE', 15)
        c = pending_env(_feed(8))
        calls = []
        c._llm_extract_batch = self._llm(calls)
        assert 'error' not in c.run()
        assert len(c.written) == 8 and _pending_lines(tmp_path) == []
        assert [x for x in calls if x[1]] == [(1, 'google/test')]  # 只有那一則送備援

    @pytest.mark.parametrize('exc,expected', [
        (requests.ReadTimeout('slow'), [1, 1, 1, 1]),
        (_inspection_error(), [1, 2, 3, 3]),
    ])
    def test_only_content_rejection_counts_toward_parking(self, pending_env, tmp_path, exc, expected):
        seen = []
        for n in range(4):
            c = pending_env([_feed(6)[5]] + _feed(1, prefix=f'n{n}'))
            c._llm_extract_batch = self._llm([], fallback_exc=exc)
            assert 'error' not in c.run()
            seen.append(_pending_lines(tmp_path)[0]['_solo_failures'])
        assert seen == expected

    def test_all_rejected_and_fallback_outage_is_a_failed_round(self, pending_env, tmp_path):
        """全部單則被擋、備援又逾時：沒標到任何一則，整輪要算失敗（不重置 consecutive_errors），項目仍留著（Codex 4914158015）。"""
        c = pending_env([_feed(6)[5]])
        c._llm_extract_batch = self._llm([], fallback_exc=requests.ReadTimeout('slow'))
        assert 'error' in c.run()
        assert c.consecutive_errors == 1
        assert [p['_solo_failures'] for p in _pending_lines(tmp_path)] == [1]

    def test_empty_setting_disables_fallback(self, pending_env, monkeypatch):
        monkeypatch.setattr(config, 'NEWS_EVENTS_OPENROUTER_FALLBACK_MODEL', '')
        c = pending_env([_feed(6)[5]])
        calls = []
        c._llm_extract_batch = self._llm(calls)
        c.run()
        assert calls == [(1, None)]
