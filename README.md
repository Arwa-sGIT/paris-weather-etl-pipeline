# Paris Weather ETL Pipeline

A small, readable data-engineering pipeline: **API -> clean -> DuckDB (SQL)
-> dashboard-ready marts**, with validation, tests, Docker and a DVC pipeline
definition. Data: Open-Meteo archive API, daily Paris weather 2023-2024.

![Temperature trend](reports/figures/temperature_trend.png)

## Results
- 731 daily rows loaded (2023-01-01 to 2024-12-31), zero missing days.
- 324 rainy days (>= 1 mm); hottest day 2024-08-12 at 35.7 C;
  wettest month August 2024.
- Marts: `monthly_weather_mart.csv`, `seasonal_weather_mart.csv`.

## Pipeline stages
1. **Extract** (`extract`): download raw JSON, keep it untouched.
2. **Transform** (`transform` + `validate`): tidy types, derived columns,
   assertions that fail loudly on missing days / impossible values.
3. **Load** (`load_and_mart`): DuckDB table + SQL aggregations for BI tools.

## Run
```bash
pip install -r requirements.txt
python src/pipeline.py
python -m pytest tests/ -q   # or: python -m unittest discover tests
```
Docker:
```bash
docker build -t weather-etl .
docker run --rm weather-etl
```
DVC (optional; stage graph in `dvc.yaml`):
```bash
pip install dvc
dvc repro
```

## Why this design
Raw data is immutable, validation sits between transform and load, and marts
are plain SQL - the same shape as larger warehouse pipelines, at a size you
can read in one sitting.
