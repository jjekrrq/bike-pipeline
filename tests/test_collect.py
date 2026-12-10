import json
import re
from unittest.mock import MagicMock

import pytest
import requests

import collect


@pytest.fixture(autouse=True)
def fake_env(monkeypatch):
    """모든 테스트에 가짜 API 키를 넣고, 재시도 대기(sleep)는 건너뛴다."""
    monkeypatch.setenv("SEOUL_API_KEY", "dummy")
    monkeypatch.setattr(collect.time, "sleep", lambda s: None)


def fake_response(data):
    res = MagicMock()
    res.json.return_value = data
    return res


def mock_get(monkeypatch, *results):
    """requests.get이 results를 차례로 반환(또는 예외 발생)하도록 바꾼다."""
    get = MagicMock(side_effect=list(results))
    monkeypatch.setattr(collect.requests, "get", get)
    return get


def test_fetch_page_success(monkeypatch):
    rows = [{"stationId": "A"}, {"stationId": "B"}]
    get = mock_get(monkeypatch, fake_response({"rentBikeStatus": {"row": rows}}))

    assert collect.fetch_page(1, 1000) == rows
    assert "/dummy/json/bikeList/1/1000/" in get.call_args.args[0]


def test_fetch_page_no_data(monkeypatch):
    mock_get(monkeypatch, fake_response({"RESULT": {"CODE": "INFO-200"}}))
    assert collect.fetch_page(1001, 2000) == []


def test_fetch_page_api_error(monkeypatch):
    mock_get(monkeypatch, fake_response({"RESULT": {"CODE": "ERROR-500"}}))
    with pytest.raises(collect.BikeApiError):
        collect.fetch_page(1, 1000)


def test_fetch_page_retry(monkeypatch):
    rows = [{"stationId": "A"}]
    get = mock_get(
        monkeypatch,
        requests.exceptions.ConnectionError("끊김"),
        requests.exceptions.Timeout("느림"),
        fake_response({"rentBikeStatus": {"row": rows}}),
    )
    assert collect.fetch_page(1, 1000) == rows
    assert get.call_count == 3


def test_save_raw(tmp_path):
    rows = [{"stationId": "A", "stationName": "가 대여소"}]
    path = collect.save_raw(rows, base=str(tmp_path))

    assert re.search(r"dt=\d{4}-\d{2}-\d{2}/hour=\d{2}\.json$", path)
    with open(path, encoding="utf-8") as f:
        assert json.load(f) == rows