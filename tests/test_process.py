import json

import process


def make_raw(tmp_path, hour, rows):
    d = tmp_path / "raw" / "dt=2026-12-10"
    d.mkdir(parents=True, exist_ok=True)
    (d / f"hour={hour}.json").write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
    return str(tmp_path / "raw")


def station(sid, parking, rack="10", lat="37.5", lon="127.0"):
    return {
        "stationId": sid, "stationName": f"{sid} 대여소", "parkingBikeTotCnt": parking,
        "rackTotCnt": rack, "shared": "50", "stationLatitude": lat, "stationLongitude": lon,
    }


def test_read_raw_extracts_dt_and_hour(spark, tmp_path):
    path = make_raw(tmp_path, "14", [station("A", "3")])
    row = process.read_raw(spark, path).first()
    assert str(row["dt"]) == "2026-12-10"
    assert row["hour"] == 14


def test_transform_cleans_and_converts(spark, tmp_path):
    path = make_raw(tmp_path, "14", [
        station("A", "0"),                    # 정상, 비어 있음
        station("A", "0"),                    # 중복 → 제거
        station("B", "5", rack="0"),          # 거치대 0 → 제거
        station("C", "5", lat="0", lon="0"),  # 좌표 0 → 제거
        station("D", "5"),                    # 정상
    ])
    df = process.transform(process.read_raw(spark, path))
    rows = {r["station_id"]: r for r in df.collect()}

    assert set(rows) == {"A", "D"}
    assert rows["A"]["is_empty"] is True
    assert rows["D"]["fill_rate"] == 0.5
    assert rows["D"]["kst_hour"] == 23        # UTC 14시 → KST 23시


def test_empty_by_hour(spark, tmp_path):
    path = make_raw(tmp_path, "14", [station("A", "0"), station("B", "0"), station("C", "4")])
    result = process.empty_by_hour(process.transform(process.read_raw(spark, path))).first()
    assert result["stations"] == 3
    assert result["empty_stations"] == 2