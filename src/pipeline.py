"""
pipeline.py
===========
PySpark ETL pipeline — financial market data lake
Medallion architecture: Bronze → Silver → Gold

Bronze  : raw CSV/JSON ingest → S3
Silver  : typed, cleaned, validated, deduplicated Parquet
Gold    : enriched with financial metrics (VWAP, SMA, Bollinger Bands,
          daily returns) using Spark window functions

Run locally (no AWS cluster needed):
    pip install -r requirements.txt
    python src/pipeline.py --local

Run on AWS EMR:
    spark-submit --master yarn src/pipeline.py \
        --raw-bucket    your-raw-bucket \
        --curated-bucket your-curated-bucket \
        --date          2024-01-15
"""

import argparse
import logging
import math
import os
from datetime import date, datetime, timedelta
from typing import List, Optional, Tuple

logging.basicConfig(
    format="%(asctime)s [%(levelname)s] %(message)s",
    level=logging.INFO,
)
log = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# Pure-Python transforms  (testable without a Spark cluster)
# ─────────────────────────────────────────────────────────────────────────────

def validate_record(row: dict) -> List[str]:
    """
    5-phase data validation gate.
    Returns a list of error strings; empty list means the record is valid.

    Phase 1: required fields present
    Phase 2: type coercion
    Phase 3: business rules (price > 0, volume >= 0)
    Phase 4: range plausibility
    Phase 5: OHLC consistency (high >= low >= 0, high >= open/close)
    """
    errors: List[str] = []
    required = ["ticker", "trade_date", "open", "high", "low", "close", "volume"]

    # Phase 1 — required fields
    for f in required:
        if row.get(f) is None or str(row.get(f, "")).strip() == "":
            errors.append(f"MISSING:{f}")
    if errors:
        return errors

    # Phase 2 — type coercion
    try:
        row["open"]   = float(row["open"])
        row["high"]   = float(row["high"])
        row["low"]    = float(row["low"])
        row["close"]  = float(row["close"])
        row["volume"] = int(float(row["volume"]))
    except (ValueError, TypeError) as e:
        errors.append(f"TYPE:{e}")
        return errors

    # Phase 3 — business rules
    if row["close"] <= 0:
        errors.append("RULE:close must be positive")
    if row["volume"] < 0:
        errors.append("RULE:volume cannot be negative")

    # Phase 4 — range plausibility
    if row["close"] > 1_000_000:
        errors.append("RANGE:close suspiciously large (>1,000,000)")

    # Phase 5 — OHLC consistency
    if row["high"] < row["low"]:
        errors.append("CONSISTENCY:high < low")
    if row["low"] < 0:
        errors.append("CONSISTENCY:low is negative")
    if row["high"] < row["close"]:
        errors.append("CONSISTENCY:high < close")
    if row["high"] < row["open"]:
        errors.append("CONSISTENCY:high < open")

    return errors


def compute_sma(prices: List[float], window: int) -> List[Optional[float]]:
    """
    Simple Moving Average.
    Returns NaN for positions before the window is fully populated.
    """
    import numpy as np
    arr = np.array(prices, dtype=float)
    result: List[Optional[float]] = [None] * len(arr)
    for i in range(window - 1, len(arr)):
        result[i] = float(round(arr[i - window + 1 : i + 1].mean(), 6))
    return result


def compute_vwap(prices: List[float], volumes: List[int]) -> float:
    """
    Volume-Weighted Average Price for a single session (all-day VWAP).
    Returns 0.0 if total volume is zero.
    """
    total_vol = sum(volumes)
    if total_vol == 0:
        return 0.0
    return round(sum(p * v for p, v in zip(prices, volumes)) / total_vol, 6)


def compute_daily_return(close: float, prev_close: float) -> Optional[float]:
    """
    Log daily return in percent.
    Returns None if either price is missing or non-positive.
    """
    if prev_close and prev_close > 0 and close and close > 0:
        return round(math.log(close / prev_close) * 100, 6)
    return None


def compute_bollinger_bands(
    prices: List[float], window: int = 20, n_std: float = 2.0
) -> Tuple[List[Optional[float]], List[Optional[float]]]:
    """
    Bollinger Bands: (upper, lower) lists.
    Returns None for positions before the window fills.
    """
    import numpy as np

    arr = np.array(prices, dtype=float)
    upper: List[Optional[float]] = [None] * len(arr)
    lower: List[Optional[float]] = [None] * len(arr)
    for i in range(window - 1, len(arr)):
        w = arr[i - window + 1 : i + 1]
        mid = w.mean()
        std = w.std()
        upper[i] = round(float(mid + n_std * std), 6)
        lower[i] = round(float(mid - n_std * std), 6)
    return upper, lower


def generate_synthetic_data(
    n_records: int = 500, ticker: str = "AAPL"
) -> List[dict]:
    """
    Generate deterministic synthetic OHLCV records for local testing.
    Uses a seeded random walk so results are reproducible.
    """
    import random

    random.seed(42)
    records = []
    price = 150.0
    base_date = date(2024, 1, 2)

    for i in range(n_records):
        change_pct = random.gauss(0, 0.015)
        price = max(1.0, price * (1 + change_pct))
        high  = price * random.uniform(1.001, 1.03)
        low   = price * random.uniform(0.97,  0.999)
        open_ = price * random.uniform(0.995, 1.005)
        # Enforce OHLC consistency
        high  = max(high,  price, open_)
        low   = min(low,   price, open_)
        vol   = int(random.uniform(1_000_000, 50_000_000))

        records.append({
            "ticker":     ticker,
            "trade_date": base_date.strftime("%Y-%m-%d"),
            "open":       round(open_, 4),
            "high":       round(high,  4),
            "low":        round(low,   4),
            "close":      round(price, 4),
            "volume":     vol,
        })
        base_date += timedelta(days=1)

    return records


# ─────────────────────────────────────────────────────────────────────────────
# Local pipeline (pandas — no Spark cluster required)
# ─────────────────────────────────────────────────────────────────────────────

def run_local_pipeline(output_dir: str = "data") -> None:
    """
    Full medallion pipeline using pandas.
    Creates bronze / silver / gold Parquet files locally.
    """
    import pandas as pd

    os.makedirs(f"{output_dir}/bronze", exist_ok=True)
    os.makedirs(f"{output_dir}/silver", exist_ok=True)
    os.makedirs(f"{output_dir}/gold",   exist_ok=True)

    # ── Bronze: raw ingest ────────────────────────────────────────────────
    log.info("BRONZE: generating synthetic market data...")
    raw_records = generate_synthetic_data(500)
    df_bronze = pd.DataFrame(raw_records)
    bronze_path = f"{output_dir}/bronze/market_data.parquet"
    df_bronze.to_parquet(bronze_path, index=False)
    log.info(f"BRONZE: {len(df_bronze)} rows → {bronze_path}")

    # ── Silver: validate + clean ──────────────────────────────────────────
    log.info("SILVER: validating records...")
    valid_records, skipped = [], 0
    for r in raw_records:
        errs = validate_record(r.copy())
        if errs:
            log.warning(f"Skipping record {r.get('trade_date')}: {errs}")
            skipped += 1
        else:
            valid_records.append(r)

    df_silver = pd.DataFrame(valid_records)
    df_silver["trade_date"] = pd.to_datetime(df_silver["trade_date"])
    df_silver = (
        df_silver
        .sort_values("trade_date")
        .drop_duplicates(subset=["ticker", "trade_date"], keep="last")
        .reset_index(drop=True)
    )

    # Data quality gate
    null_pct = df_silver[["close", "volume"]].isnull().mean()
    for col, pct in null_pct.items():
        if pct > 0.01:
            raise RuntimeError(
                f"QUALITY GATE FAILED: {col} null rate {pct:.1%} exceeds 1%"
            )

    silver_path = f"{output_dir}/silver/market_data.parquet"
    df_silver.to_parquet(silver_path, index=False)
    log.info(f"SILVER: {len(df_silver)} rows ({skipped} skipped) → {silver_path}")

    # ── Gold: enrich with financial metrics ───────────────────────────────
    log.info("GOLD: computing financial metrics...")
    df_gold = df_silver.copy()
    closes  = df_gold["close"].tolist()
    volumes = df_gold["volume"].tolist()

    df_gold["sma_20"]  = compute_sma(closes, 20)
    df_gold["sma_50"]  = compute_sma(closes, 50)
    df_gold["vwap"]    = compute_vwap(closes, volumes)

    bb_upper, bb_lower = compute_bollinger_bands(closes, 20)
    df_gold["bb_upper"] = bb_upper
    df_gold["bb_lower"] = bb_lower

    df_gold["daily_return_pct"] = [None] + [
        compute_daily_return(closes[i], closes[i - 1])
        for i in range(1, len(closes))
    ]

    # Bollinger band signal
    df_gold["bb_signal"] = "normal"
    df_gold.loc[
        (df_gold["close"] > df_gold["bb_upper"]) & df_gold["bb_upper"].notna(),
        "bb_signal"
    ] = "overbought"
    df_gold.loc[
        (df_gold["close"] < df_gold["bb_lower"]) & df_gold["bb_lower"].notna(),
        "bb_signal"
    ] = "oversold"

    # Final quality gate on gold
    null_pct_sma = df_gold["sma_20"].isna().mean()
    if null_pct_sma > 0.15:
        raise RuntimeError(
            f"QUALITY GATE FAILED: sma_20 null rate {null_pct_sma:.1%} exceeds 15%"
        )

    gold_path = f"{output_dir}/gold/market_data_enriched.parquet"
    df_gold.to_parquet(gold_path, index=False)

    log.info(
        f"GOLD: {len(df_gold)} rows → {gold_path} | "
        f"SMA20 [{df_gold['sma_20'].dropna().min():.2f}, "
        f"{df_gold['sma_20'].dropna().max():.2f}] | "
        f"VWAP: {df_gold['vwap'].iloc[0]:.2f}"
    )

    print("\n" + "=" * 55)
    print("Pipeline complete — medallion layers written:")
    print(f"  Bronze : {bronze_path}  ({len(df_bronze)} rows)")
    print(f"  Silver : {silver_path}  ({len(df_silver)} rows)")
    print(f"  Gold   : {gold_path}   ({len(df_gold)} rows)")
    print("=" * 55)


# ─────────────────────────────────────────────────────────────────────────────
# AWS EMR PySpark pipeline  (requires a running Spark cluster)
# ─────────────────────────────────────────────────────────────────────────────

def run_emr_pipeline(
    raw_bucket: str, curated_bucket: str, run_date: str
) -> None:
    """
    PySpark ETL on AWS EMR.
    Reads raw Parquet from S3, validates, computes metrics with window
    functions, writes gold layer back to S3.
    """
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F
        from pyspark.sql.window import Window
    except ImportError:
        raise RuntimeError(
            "PySpark not installed. Use --local for local mode, "
            "or install pyspark: pip install pyspark"
        )

    spark = (
        SparkSession.builder
        .appName("aws-data-lake-pipeline")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    log.info(f"Spark version: {spark.version}")

    raw_path = f"s3://{raw_bucket}/market_data/date={run_date}/"
    log.info(f"Reading from: {raw_path}")

    df_raw = spark.read.parquet(raw_path)
    df_raw.createOrReplaceTempView("raw")

    # Silver: cast types + validate
    df_silver = spark.sql("""
        SELECT
            ticker,
            CAST(trade_date AS DATE)   AS trade_date,
            CAST(open        AS DOUBLE) AS open,
            CAST(high        AS DOUBLE) AS high,
            CAST(low         AS DOUBLE) AS low,
            CAST(close       AS DOUBLE) AS close,
            CAST(volume      AS LONG)   AS volume
        FROM raw
        WHERE ticker   IS NOT NULL
          AND trade_date IS NOT NULL
          AND CAST(close  AS DOUBLE) > 0
          AND CAST(volume AS LONG)  >= 0
          AND CAST(high   AS DOUBLE) >= CAST(low AS DOUBLE)
    """)

    # Deduplicate
    w_dedup = Window.partitionBy("ticker", "trade_date").orderBy(
        F.col("volume").desc()
    )
    df_silver = (
        df_silver
        .withColumn("row_num", F.row_number().over(w_dedup))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

    row_count = df_silver.count()
    log.info(f"Silver layer: {row_count:,} rows after validation")

    # Gold: financial metrics with window functions
    w_ticker = Window.partitionBy("ticker").orderBy("trade_date")
    w_20     = w_ticker.rowsBetween(-19, 0)
    w_50     = w_ticker.rowsBetween(-49, 0)

    df_gold = (
        df_silver
        .withColumn("sma_20",  F.round(F.avg("close").over(w_20),  6))
        .withColumn("sma_50",  F.round(F.avg("close").over(w_50),  6))
        .withColumn("prev_close", F.lag("close").over(w_ticker))
        .withColumn("daily_return_pct",
            F.round(F.log(F.col("close") / F.col("prev_close")) * 100, 6))
        .withColumn("vol_sum_20", F.sum("volume").over(w_20))
        .withColumn("vwap",
            F.round(
                F.sum(F.col("close") * F.col("volume")).over(w_20)
                / F.col("vol_sum_20"),
                6
            )
        )
        .withColumn("bb_mid",   F.avg("close").over(w_20))
        .withColumn("bb_std",   F.stddev("close").over(w_20))
        .withColumn("bb_upper", F.round(F.col("bb_mid") + 2 * F.col("bb_std"), 6))
        .withColumn("bb_lower", F.round(F.col("bb_mid") - 2 * F.col("bb_std"), 6))
        .withColumn("bb_signal",
            F.when(F.col("close") > F.col("bb_upper"), "overbought")
             .when(F.col("close") < F.col("bb_lower"), "oversold")
             .otherwise("normal")
        )
        .drop("prev_close", "vol_sum_20", "bb_mid", "bb_std")
        .repartition(4, "ticker")
    )

    gold_path = f"s3://{curated_bucket}/market_data/date={run_date}/"
    df_gold.write.mode("overwrite").parquet(gold_path)
    log.info(f"Gold layer written to: {gold_path}")
    spark.stop()


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="AWS data lake pipeline — local or EMR mode"
    )
    parser.add_argument("--local",          action="store_true",
                        help="Run local pandas pipeline (no AWS required)")
    parser.add_argument("--raw-bucket",     default="",
                        help="S3 raw data bucket name (EMR mode)")
    parser.add_argument("--curated-bucket", default="",
                        help="S3 curated data bucket name (EMR mode)")
    parser.add_argument("--date",
                        default=datetime.today().strftime("%Y-%m-%d"),
                        help="Processing date YYYY-MM-DD (EMR mode, default: today)")
    args = parser.parse_args()

    if args.local:
        run_local_pipeline()
    else:
        if not args.raw_bucket or not args.curated_bucket:
            parser.error("--raw-bucket and --curated-bucket are required for EMR mode")
        run_emr_pipeline(args.raw_bucket, args.curated_bucket, args.date)
