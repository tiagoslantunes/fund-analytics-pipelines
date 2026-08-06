import tempfile
import unittest
from pathlib import Path

import pandas as pd

from pipelines import _coerce_numeric, ensure_dir


class PipelineHelperTests(unittest.TestCase):
    def test_ensure_dir_creates_nested_folder(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "nested" / "output"
            self.assertEqual(ensure_dir(target), target)
            self.assertTrue(target.is_dir())

    def test_numeric_coercion_accepts_decimal_commas(self):
        values = pd.Series(["1,5", " 2.0 ", "invalid"])
        result = _coerce_numeric(values)
        self.assertEqual(result.iloc[0], 1.5)
        self.assertEqual(result.iloc[1], 2.0)
        self.assertTrue(pd.isna(result.iloc[2]))


if __name__ == "__main__":
    unittest.main()
