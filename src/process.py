"""
Step 3: raw 영역의 따릉이 대여소 현황(JSON)을 Spark로 정제하고 분석한다.

입력:  raw/bike_status/dt=YYYY-MM-DD/hour=HH.json   (UTC 기준)
출력:  processed/bike_status/dt=YYYY-MM-DD/*.parquet  (정제 데이터)
       processed/analysis/<분석명>/*.parquet          (분석 결과)

실행 예:
    python src/process.py                                  # 로컬 모드
    SPARK_MASTER=spark://spark-master:7077 python src/process.py
"""
import os

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

load_dotenv() 

RAW_PATH = os.environ.get("RAW_PATH", "./raw/bike_status")
PROCESSED_PATH = os.environ.get("PROCESSED_PATH", "./processed")
SPARK_MASTER = os.environ.get("SPARK_MASTER", "local[*]")
LOCAL_TZ = "Asia/Seoul"


def build_spark(app_name="bike-process"):
    builder = (
        SparkSession.builder.appName(app_name)
        .master(SPARK_MASTER)
        .config("spark.sql.session.timeZone", "UTC")  # 저장된 시각을 UTC로 해석
        .config("spark.sql.shuffle.partitions", "8")  # 데이터가 작으니 기본값 200은 과함
    )
    if SPARK_MASTER.startswith("spark://"):
        builder = builder.config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "spark-master"))
    return builder.getOrCreate()


def read_raw(spark, path=RAW_PATH):
    """raw 폴더 전체를 읽는다.

    - dt  : 폴더 이름(dt=...)에서 Spark가 자동으로 컬럼을 만든다 (partition discovery)
    - hour: 파일 이름(hour=HH.json)에 있어서 자동 인식이 안 되므로 파일 경로에서 직접 뽑는다
    """
    return (
        spark.read.option("basePath", path)
        .json(path)
        .withColumn("source_file", F.input_file_name())
        .withColumn("hour", F.regexp_extract("source_file", r"hour=(\d{2})", 1).cast("int"))
    )


def transform(df: DataFrame) -> DataFrame:
    """타입 변환 → 시간 컬럼 → 정제 → 파생 컬럼."""
    typed = (
        df.select(
            F.col("stationId").alias("station_id"),
            F.col("stationName").alias("station_name"),
            F.col("parkingBikeTotCnt").cast("int").alias("parking_bikes"),
            F.col("rackTotCnt").cast("int").alias("rack_total"),
            F.col("shared").cast("int").alias("shared_pct"),
            F.col("stationLatitude").cast("double").alias("lat"),
            F.col("stationLongitude").cast("double").alias("lon"),
            F.col("dt").cast("string").alias("dt"),
            F.col("hour"),
        )
        # 수집 시각: dt + hour → UTC timestamp → KST
        .withColumn(
            "collected_at_utc",
            F.to_timestamp(F.concat_ws(" ", "dt", F.format_string("%02d:00:00", "hour"))),
        )
        .withColumn("collected_at_kst", F.from_utc_timestamp("collected_at_utc", LOCAL_TZ))
        .withColumn("kst_hour", F.hour("collected_at_kst"))
    )

    cleaned = (
        typed.dropna(subset=["station_id", "parking_bikes", "rack_total", "collected_at_utc"])
        .filter(F.col("rack_total") > 0)                           # 거치대 0 → 비율 계산 불가, 운영 안 하는 대여소
        .filter((F.col("lat") != 0) & (F.col("lon") != 0))         # 좌표 0 → 잘못된 위치 정보
        .dropDuplicates(["station_id", "collected_at_utc"])        # 같은 시각 같은 대여소 중복 제거
    )

    return (
        cleaned.withColumn("is_empty", F.col("parking_bikes") == 0)
        .withColumn("fill_rate", F.round(F.col("parking_bikes") / F.col("rack_total"), 3))
    )


def empty_by_hour(df: DataFrame) -> DataFrame:
    """KST 시간대별: 자전거가 0대인 대여소 수와 비율."""
    return (
        df.groupBy("kst_hour")
        .agg(
            F.count("*").alias("stations"),
            F.sum(F.col("is_empty").cast("int")).alias("empty_stations"),
        )
        .withColumn("empty_pct", F.round(F.col("empty_stations") / F.col("stations") * 100, 1))
        .orderBy("kst_hour")
    )


def top_empty_stations(df: DataFrame, n=10) -> DataFrame:
    """가장 자주 비어 있는 대여소 TOP N."""
    return (
        df.groupBy("station_id", "station_name")
        .agg(
            F.count("*").alias("observations"),
            F.sum(F.col("is_empty").cast("int")).alias("empty_count"),
        )
        .withColumn("empty_pct", F.round(F.col("empty_count") / F.col("observations") * 100, 1))
        .orderBy(F.desc("empty_count"), F.desc("empty_pct"))
        .limit(n)
    )


def top_full_stations(df: DataFrame, n=10) -> DataFrame:
    """자전거가 가장 많이 쌓이는(반납이 몰리는) 대여소 TOP N."""
    return (
        df.groupBy("station_id", "station_name")
        .agg(
            F.round(F.avg("fill_rate"), 3).alias("avg_fill_rate"),
            F.round(F.avg("parking_bikes"), 1).alias("avg_parking_bikes"),
        )
        .orderBy(F.desc("avg_fill_rate"))
        .limit(n)
    )


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw = read_raw(spark)
    clean = transform(raw).cache()
    print(f"raw {raw.count():,}건 → 정제 후 {clean.count():,}건")

    # 정제 데이터: dt 단위로 저장. 바뀐 dt 파티션만 덮어쓴다 (전체 삭제 방지)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    clean.write.mode("overwrite").partitionBy("dt").parquet(f"{PROCESSED_PATH}/bike_status")

    analyses = {
        "empty_by_hour": empty_by_hour(clean),
        "top_empty_stations": top_empty_stations(clean),
        "top_full_stations": top_full_stations(clean),
    }
    for name, result in analyses.items():
        print(f"=== {name} ===")
        result.show(truncate=False)
        result.write.mode("overwrite").parquet(f"{PROCESSED_PATH}/analysis/{name}")

    print(f"저장 완료 → {PROCESSED_PATH}/")
    spark.stop()


if __name__ == "__main__":
    main()