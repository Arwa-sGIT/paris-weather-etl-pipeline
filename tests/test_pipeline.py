import sys
import unittest
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from pipeline import transform, validate  # noqa: E402


def sample_payload():
    return {"daily": {
        "time": ["2024-01-01", "2024-01-02"],
        "temperature_2m_max": [10.0, 12.0],
        "temperature_2m_min": [4.0, 5.0],
        "precipitation_sum": [0.0, 3.2],
        "wind_speed_10m_max": [20.0, 25.0],
    }}


class TestTransform(unittest.TestCase):
    def test_derived_columns(self):
        df = transform(sample_payload())
        self.assertEqual(list(df.is_rainy), [False, True])
        self.assertAlmostEqual(df.temp_mean_c.iloc[0], 7.0)

    def test_validate_rejects_impossible_temperature(self):
        df = pd.DataFrame({
            "date": pd.to_datetime(["2024-01-01"]),
            "temp_max_c": [3.0], "temp_min_c": [9.0],
            "precipitation_mm": [0.0],
        })
        with self.assertRaises(AssertionError):
            validate(df)


    def test_validate_rejects_missing_precipitation(self):
        df = pd.DataFrame({
            "date": pd.to_datetime(["2024-01-01"]),
            "temp_max_c": [10.0], "temp_min_c": [4.0],
            "precipitation_mm": [None], "wind_max_kmh": [20.0],
        })
        with self.assertRaises(AssertionError):
            validate(df)


if __name__ == "__main__":
    unittest.main()
