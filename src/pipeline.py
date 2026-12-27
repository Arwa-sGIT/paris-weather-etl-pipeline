"""Small, readable ETL pipeline: Open-Meteo API -> clean CSV -> DuckDB -> marts.

Stages (mirrored in dvc.yaml):
  1. extract   download daily Paris weather as raw JSON
  2. transform validate + clean into a tidy CSV
  3. load      load into DuckDB and build SQL marts for dashboards
"""
import json
from pathlib import Path

import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw" / "paris_weather.json"
CLEAN = ROOT / "data" / "processed" / "daily_weather.csv"
DB = ROOT / "data" / "processed" / "weather.duckdb"
MARTS = ROOT / "data" / "processed"
FIGURES = ROOT / "reports" / "figures"

API_URL = "https://archive-api.open-meteo.com/v1/archive"
PARAMS = {
    "latitude": 48.8566, "longitude": 2.3522,
    "start_date": "2023-01-01", "end_date": "2024-12-31",
    "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max",
    "timezone": "Europe/Paris",
}


def extract() -> dict:
    RAW.parent.mkdir(parents=True, exist_ok=True)
    if RAW.exists():
        return json.loads(RAW.read_text())
    response = requests.get(API_URL, params=PARAMS, timeout=60)
    response.raise_for_status()
    payload = response.json()
    RAW.write_text(json.dumps(payload))
    return payload


def transform(payload: dict) -> pd.DataFrame:
    daily = payload["daily"]
    df = pd.DataFrame({
        "date": pd.to_datetime(daily["time"]),
        "temp_max_c": daily["temperature_2m_max"],
        "temp_min_c": daily["temperature_2m_min"],
        "precipitation_mm": daily["precipitation_sum"],
        "wind_max_kmh": daily["wind_speed_10m_max"],
    })
    df["temp_mean_c"] = (df.temp_max_c + df.temp_min_c) / 2
    df["is_rainy"] = df.precipitation_mm >= 1.0
    df = df.drop_duplicates("date").sort_values("date")
    validate(df)
    return df


def validate(df: pd.DataFrame) -> None:
    """Fail loudly instead of silently loading bad data."""
    assert df["date"].is_monotonic_increasing, "dates must be sorted"
    assert df["date"].is_unique, "one row per day"
    assert df[["temp_max_c", "temp_min_c"]].notna().all().all(), "missing temperatures"
    assert (df.temp_max_c >= df.temp_min_c).all(), "max below min temperature"
    assert df[["precipitation_mm", "wind_max_kmh"]].notna().all().all(), \
        "missing precipitation/wind"
    assert (df.precipitation_mm >= 0).all(), "negative precipitation"
    assert (df.wind_max_kmh >= 0).all(), "negative wind speed"
    expected = pd.date_range(df.date.min(), df.date.max(), freq="D")
    assert len(df) == len(expected), "missing days in the series"


def load_and_mart(df: pd.DataFrame) -> dict:
    con = duckdb.connect(str(DB))
    con.execute("CREATE OR REPLACE TABLE daily_weather AS SELECT * FROM df")
    monthly = con.execute("""
        SELECT date_trunc('month', date) AS month,
               round(avg(temp_mean_c), 2) AS avg_temp_c,
               round(sum(precipitation_mm), 1) AS total_rain_mm,
               sum(CASE WHEN is_rainy THEN 1 ELSE 0 END) AS rainy_days,
               round(max(wind_max_kmh), 1) AS max_wind_kmh
        FROM daily_weather GROUP BY 1 ORDER BY 1
    """).df()
    seasons = con.execute("""
        SELECT CASE WHEN month(date) IN (12,1,2) THEN 'Winter'
                    WHEN month(date) IN (3,4,5) THEN 'Spring'
                    WHEN month(date) IN (6,7,8) THEN 'Summer'
                    ELSE 'Autumn' END AS season,
               round(avg(temp_mean_c), 2) AS avg_temp_c,
               round(avg(precipitation_mm), 2) AS avg_daily_rain_mm,
               count(*) AS days
        FROM daily_weather GROUP BY 1
    """).df()
    monthly.to_csv(MARTS / "monthly_weather_mart.csv", index=False)
    seasons.to_csv(MARTS / "seasonal_weather_mart.csv", index=False)
    summary = {
        "rows_loaded": int(len(df)),
        "period": [str(df.date.min().date()), str(df.date.max().date())],
        "rainy_days": int(df.is_rainy.sum()),
        "hottest_day": str(df.loc[df.temp_max_c.idxmax(), "date"].date()),
        "max_temp_c": float(df.temp_max_c.max()),
        "wettest_month": str(monthly.loc[monthly.total_rain_mm.idxmax(), "month"].date()),
    }
    con.close()
    return summary


def charts(df: pd.DataFrame) -> None:
    FIGURES.mkdir(parents=True, exist_ok=True)
    rolling = df.set_index("date")["temp_mean_c"].rolling(30).mean()
    rolling.plot(color="#c0392b")
    plt.title("Paris mean temperature - 30-day rolling average")
    plt.ylabel("Degrees C")
    plt.tight_layout(); plt.savefig(FIGURES / "temperature_trend.png", dpi=160); plt.close()

    monthly_rain = df.set_index("date")["precipitation_mm"].resample("ME").sum()
    monthly_rain.plot.bar(color="#2456a6")
    plt.title("Paris monthly rainfall (mm)")
    plt.xticks(rotation=45, ha="right")
    plt.tight_layout(); plt.savefig(FIGURES / "monthly_rainfall.png", dpi=160); plt.close()


def main() -> None:
    df = transform(extract())
    CLEAN.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(CLEAN, index=False)
    summary = load_and_mart(df)
    charts(df)
    (ROOT / "reports" / "run_summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
