import os, json, time
from datetime import datetime
import requests


PAGE_SIZE = 1000
MAX_RETRIES = 3        # ← 추가: 최대 시도 횟수
TIMEOUT_SEC = 10       # ← 추가: 응답 대기 시간(초)


def fetch_page(first_num, last_num):
    key = os.environ["SEOUL_API_KEY"]
    """한 페이지 호출. 성공하면 row 리스트를, 데이터가 없으면 빈 리스트를 반환."""
    url = f"http://openapi.seoul.go.kr:8088/{key}/json/bikeList/{first_num}/{last_num}/"

    # ← 추가: 재시도 + timeout
    for attempt in range(MAX_RETRIES):
        try:
            res = requests.get(url, timeout=TIMEOUT_SEC)
            res.raise_for_status()
            data = res.json()
            break                                   # 성공 → 반복 탈출
        except requests.exceptions.RequestException as e:
            print(f"[{first_num}~{last_num}] {attempt + 1}번째 시도 실패: {e}")
            time.sleep(2 ** attempt)                # 1초, 2초, 4초로 점점 길게 대기
    else:
        raise Exception(f"[{first_num}~{last_num}] {MAX_RETRIES}번 모두 실패")

    if "rentBikeStatus" not in data:
        code = data["RESULT"]["CODE"]
        if code == "INFO-200":          # 데이터 없음 → 정상 종료
            return []
        raise Exception(f"API 에러: {data['RESULT']}")   # 진짜 에러 → 멈춤

    return data["rentBikeStatus"]["row"]


def fetch_all():
    """페이지네이션으로 전체 대여소 수집."""
    all_rows = []
    first_num = 1
    while True:
        last_num = first_num + PAGE_SIZE - 1
        rows = fetch_page(first_num, last_num)
        all_rows.extend(rows)

        if len(rows) < PAGE_SIZE:       # 마지막 페이지라면
            break

        first_num = last_num + 1
    return all_rows


def save_raw(rows):
    """raw 영역에 저장하고 저장한 경로를 반환. (시간 기준: UTC)"""
    now = datetime.now()
    now_date = now.strftime("%Y-%m-%d")
    now_hour = now.strftime("%H")

    file_dir = f"./raw/bike_status/dt={now_date}"
    os.makedirs(file_dir, exist_ok=True)
    file_name = f"{file_dir}/hour={now_hour}.json"

    with open(file_name, "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False)

    return file_name


if __name__ == "__main__":
    rows = fetch_all()
    path = save_raw(rows)
    print(f"{len(rows)}건 저장 완료 → {path}")