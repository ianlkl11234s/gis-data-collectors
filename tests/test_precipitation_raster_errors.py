"""COL-PRECIP-1：上游非 2xx／缺 metadata 要記成錯誤；全部頻道失敗時整輪帶 _collector_error。"""
from unittest.mock import MagicMock

from collectors.precipitation_raster import PrecipitationRasterCollector


def _collector(resp):
    c = PrecipitationRasterCollector.__new__(PrecipitationRasterCollector)
    c.ch_list = [1, 3]
    c._r2 = None
    c._get_token = MagicMock(return_value="t")
    c._session = MagicMock()
    c._session.get.return_value = resp
    c._upload_to_r2 = MagicMock(return_value=None)
    return c


def _resp(ok=True, status=200, headers=None, content=b""):
    r = MagicMock()
    r.ok, r.status_code, r.text, r.headers, r.content = ok, status, "upstream says no", headers or {}, content
    return r


def test_http_error_on_every_channel_is_collector_error(monkeypatch):
    monkeypatch.setattr("collectors.precipitation_raster.publish_frames", MagicMock())
    c = _collector(_resp(ok=False, status=503))
    result = c.collect()
    assert result["frame_count"] == 0
    assert len(result["errors"]) == 2 and "HTTP 503" in result["errors"][0]
    assert "_collector_error" in result


def test_missing_metadata_header_is_an_error(monkeypatch):
    monkeypatch.setattr("collectors.precipitation_raster.publish_frames", MagicMock())
    c = _collector(_resp(headers={}))
    result = c.collect()
    assert result["errors"] and "RasterMepMetaData" in result["errors"][0]
    assert "_collector_error" in result
