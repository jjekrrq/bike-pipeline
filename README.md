# 🚲 Bike Pipeline

서울시 따릉이 대여소 실시간 현황을 주기적으로 수집·가공·분석하는 데이터 파이프라인 프로젝트입니다.
데이터 엔지니어링(Spark, Airflow, Kafka)과 DevOps(CI/CD, Docker, Terraform)를 함께 학습하는 것을 목표로 합니다.

## 아키텍처

```
서울시 Open API (bikeList)
        │  collect.py (Python, requests)
        ▼
raw/bike_status/dt=YYYY-MM-DD/hour=HH.json      ← 원본 그대로 보존 (Raw Zone)
        │  Spark (예정)
        ▼
processed/bike_status/dt=YYYY-MM-DD/*.parquet   ← 타입 변환·정제 (Processed Zone)
        │
        ▼
BigQuery / 대시보드 (예정)
```

- **구조**: ETL. 원본을 Raw Zone에 먼저 보존하고, Spark로 변환한 뒤 적재합니다.
- **멱등성**: 같은 시간대에 재실행하면 같은 파일을 덮어쓰므로 중복 데이터가 생기지 않습니다.

## 프로젝트 구조

```
bike-pipeline/
├── src/
│   └── collect.py            # API 수집 스크립트
├── tests/
│   └── test_collect.py       # 단위 테스트
├── requirements.txt          # 실행용 의존성
├── requirements-dev.txt      # 개발/테스트용 의존성
└── README.md
```

## 실행 방법

### 1. 인증키 발급
[서울 열린데이터광장](https://data.seoul.go.kr)에서 일반 인증키를 발급받습니다.

### 2. 설치
```bash
pip install -r requirements-dev.txt
```

### 3. 수집 실행
```bash
export SEOUL_API_KEY=발급받은_인증키
python src/collect.py
```

실행 결과 예시:
```
2xxx건 저장 완료 → ./raw/bike_status/dt=2026-12-03/hour=14.json
```

### 4. 테스트
```bash
pytest
```

## 주요 설계

| 항목 | 내용 |
|---|---|
| 페이지네이션 | API 1회 최대 1,000건 제한 → 1,000건씩 나눠 호출 후 병합 |
| 에러 처리 | `INFO-200`(데이터 없음)은 정상 종료, 그 외 에러 코드는 예외 발생 |
| 재시도 | 네트워크 오류 시 최대 3회 재시도, 지수 백오프(1s → 2s → 4s) |
| 타임아웃 | 요청당 10초 |
| 부분 실패 방지 | 모든 페이지 수집에 성공한 경우에만 파일 저장 |
| 보안 | 인증키는 환경변수로 관리, 저장소에 포함하지 않음 |

## ⚠️ 참고 사항

- **시간 기준: UTC**. 저장 경로의 `dt`, `hour`는 UTC 기준이며, 분석 단계에서 KST로 변환합니다.
- `raw/`, `.env`는 `.gitignore`로 저장소에서 제외됩니다.

## 로드맵

### 데이터 파이프라인
- [x] Step 2. API 수집 스크립트 (페이지네이션, 에러 처리, 재시도)
- [ ] Step 3. Spark로 가공 (타입 변환, 정제, 분석)
- [ ] Step 4. GCP 이전 (GCS, BigQuery)
- [ ] Step 5. Airflow로 스케줄링
- [ ] Step 6. Kafka + Spark Structured Streaming

### DevOps
- [x] D1. Git/GitHub 저장소 구성
- [ ] D2. pytest 단위 테스트 (API mock)
- [ ] D3. GitHub Actions CI (lint, test)
- [ ] D4. Docker 이미지화
- [ ] D5. Terraform으로 GCP 인프라 구성
- [ ] D6. CD (Artifact Registry, Cloud Run Job)
- [ ] D7. 모니터링 및 알림

## 기술 스택

Python · requests · Apache Spark · Docker · GitHub Actions · (예정) GCP, Terraform, Airflow, Kafka
