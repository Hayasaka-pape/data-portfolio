"""公開気象データ（Open-Meteo Archive API）を取得し、raw 層に Parquet で保存する。

- APIキー不要の公開APIを使用する。
- 取得対象: 日本の5都市の日次気象データ（最高/最低気温、降水量、最大風速）。
- 冪等性: 同じパラメータで再実行すると raw ファイルを上書きし、結果は同じになる。
- 失敗時の扱い: APIに到達できない場合は例外で終了する（Dagster 側でリトライされる）。
  ローカルでオフライン検証したい場合は data/sample/ のサンプルを使う
  （--use-sample オプション）。
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd
import requests

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
SAMPLE_FILE = PROJECT_ROOT / "data" / "sample" / "weather_daily_sample.csv"

API_URL = "https://archive-api.open-meteo.com/v1/archive"

# 対象都市（city_code は気象庁の府県予報区コードに寄せた自前の安定キー）
CITIES = [
    {"city_code": "016000", "city_name": "札幌", "latitude": 43.06, "longitude": 141.35},
    {"city_code": "130000", "city_name": "東京", "latitude": 35.68, "longitude": 139.69},
    {"city_code": "230000", "city_name": "名古屋", "latitude": 35.18, "longitude": 136.91},
    {"city_code": "270000", "city_name": "大阪", "latitude": 34.69, "longitude": 135.50},
    {"city_code": "400000", "city_name": "福岡", "latitude": 33.59, "longitude": 130.40},
]

DAILY_VARIABLES = [
    "temperature_2m_max",
    "temperature_2m_min",
    "temperature_2m_mean",
    "precipitation_sum",
    "wind_speed_10m_max",
]


def fetch_city(city: dict, start_date: str, end_date: str) -> pd.DataFrame:
    params = {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "start_date": start_date,
        "end_date": end_date,
        "daily": ",".join(DAILY_VARIABLES),
        "timezone": "Asia/Tokyo",
    }
    resp = requests.get(API_URL, params=params, timeout=60)
    resp.raise_for_status()
    daily = resp.json()["daily"]

    df = pd.DataFrame(
        {
            "city_code": city["city_code"],
            "city_name": city["city_name"],
            "date": daily["time"],
            "temperature_max_c": daily["temperature_2m_max"],
            "temperature_min_c": daily["temperature_2m_min"],
            "temperature_mean_c": daily["temperature_2m_mean"],
            "precipitation_mm": daily["precipitation_sum"],
            "wind_speed_max_kmh": daily["wind_speed_10m_max"],
        }
    )
    return df


def main() -> int:
    parser = argparse.ArgumentParser(description="Fetch daily weather data into raw layer")
    parser.add_argument("--start-date", default="2023-01-01")
    parser.add_argument("--end-date", default="2024-12-31")
    parser.add_argument(
        "--use-sample",
        action="store_true",
        help="APIを使わず同梱サンプルデータから raw を生成する（オフライン検証用）",
    )
    args = parser.parse_args()

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    out_path = RAW_DIR / "weather_daily.parquet"

    if args.use_sample:
        if not SAMPLE_FILE.exists():
            print(f"sample file not found: {SAMPLE_FILE}", file=sys.stderr)
            return 1
        df = pd.read_csv(SAMPLE_FILE, dtype={"city_code": str})
        print(f"loaded sample data: {len(df)} rows from {SAMPLE_FILE}")
    else:
        frames = []
        for city in CITIES:
            cdf = fetch_city(city, args.start_date, args.end_date)
            print(f"fetched {city['city_name']}: {len(cdf)} rows")
            frames.append(cdf)
        df = pd.concat(frames, ignore_index=True)

    df["date"] = pd.to_datetime(df["date"]).dt.date
    df = df.sort_values(["city_code", "date"]).reset_index(drop=True)
    df.to_parquet(out_path, index=False)

    meta = {
        "source": "Open-Meteo Archive API (https://archive-api.open-meteo.com/v1/archive)",
        "rows": len(df),
        "cities": [c["city_name"] for c in CITIES],
        "start_date": str(df["date"].min()),
        "end_date": str(df["date"].max()),
        "used_sample": bool(args.use_sample),
    }
    (RAW_DIR / "weather_daily.meta.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(f"wrote {out_path} ({len(df)} rows)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
