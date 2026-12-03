import json
import pytest
import collect


# ─────────────────────────────────────────
# 가짜 응답: 진짜 requests 응답인 척하는 객체
# ─────────────────────────────────────────
class FakeResponse:
    def __init__(self, data):
        self.data = data          # 돌려줄 내용을 미리 저장

    def raise_for_status(self):
        pass                      # "HTTP 에러 없음"인 척

    def json(self):
        return self.data          # 저장해 둔 내용을 그대로 돌려줌


# (기존 save_raw 테스트는 그대로 두세요)


# ─────────────────────────────────────────
# ① 정상 응답이 오면 → row 리스트를 돌려줘야 함
# ─────────────────────────────────────────
def test_fetch_page_success(monkeypatch):
    monkeypatch.setenv("SEOUL_API_KEY", "fake-key")

    fake_data = {"rentBikeStatus": {"row": [{"stationName": "A"}, {"stationName": "B"}]}}

    def fake_get(url, timeout):
        return FakeResponse(fake_data)

    monkeypatch.setattr(collect.requests, "get", fake_get)

    rows = collect.fetch_page(1, 1000)
    assert len(rows) == 2


# ─────────────────────────────────────────
# ② INFO-200(데이터 없음)이 오면 → 빈 리스트를 돌려줘야 함
# ─────────────────────────────────────────
def test_fetch_page_no_data(monkeypatch):
    monkeypatch.setenv("SEOUL_API_KEY", "fake-key")

    fake_data = {"RESULT": {"CODE": "INFO-200", "MESSAGE": "해당하는 데이터가 없습니다."}}

    def fake_get(url, timeout):
        return FakeResponse(fake_data)

    monkeypatch.setattr(collect.requests, "get", fake_get)

    rows = collect.fetch_page(1, 1000)
    assert rows == []


# ─────────────────────────────────────────
# ③ 진짜 에러가 오면 → 예외가 발생해야 함
# ─────────────────────────────────────────
def test_fetch_page_api_error(monkeypatch):
    monkeypatch.setenv("SEOUL_API_KEY", "fake-key")

    fake_data = {"RESULT": {"CODE": "ERROR-336", "MESSAGE": "1000건 초과"}}

    def fake_get(url, timeout):
        return FakeResponse(fake_data)

    monkeypatch.setattr(collect.requests, "get", fake_get)

    with pytest.raises(Exception):
        collect.fetch_page(1, 1000)


# ─────────────────────────────────────────
# ④ 2번 실패하고 3번째에 성공하면 → 결과는 정상, 호출은 3번
# ─────────────────────────────────────────
def test_fetch_page_retry(monkeypatch):
    monkeypatch.setenv("SEOUL_API_KEY", "fake-key")
    monkeypatch.setattr(collect.time, "sleep", lambda s: None)   # 기다리지 않게

    calls = []   # 호출될 때마다 하나씩 쌓아서 횟수를 셈

    def fake_get(url, timeout):
        calls.append(1)
        if len(calls) < 3:
            raise collect.requests.exceptions.ConnectionError("네트워크 끊김")
        return FakeResponse({"rentBikeStatus": {"row": [{"stationName": "A"}]}})

    monkeypatch.setattr(collect.requests, "get", fake_get)

    rows = collect.fetch_page(1, 1000)
    assert len(rows) == 1
    assert len(calls) == 3