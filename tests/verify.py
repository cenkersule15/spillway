import csv
import io
import json
from pathlib import Path
import random
import subprocess
import tempfile
import unittest

BINARY = Path(__file__).resolve().parents[1] / "target/release/spillway"


class AggregationTest(unittest.TestCase):
    def invoke(self, contents, budget, min_value=-90):
        with tempfile.TemporaryDirectory() as work:
            proc = subprocess.run(
                [str(BINARY), str(budget), str(min_value), "-", work],
                input=contents, capture_output=True, text=True,
            )
            self.assertEqual(list(Path(work).iterdir()), [])
            return proc

    def test_external_merge_matches_in_memory_and_reference(self):
        rng = random.Random(42)
        rows = [(rng.randint(-30, 30), rng.randint(-200, 200)) for _ in range(2517)]
        source = "".join(f"{key},{amount}\n" for key, amount in rows)
        expected = {}
        for key, amount in rows:
            if amount >= -90:
                n, total = expected.get(key, (0, 0))
                expected[key] = (n + 1, total + amount)
        for budget in (16, 512, 65536):
            p = self.invoke(source, budget)
            self.assertEqual(p.returncode, 0, p.stderr)
            csv_rows = list(csv.reader(io.StringIO(p.stdout)))[1:]
            self.assertEqual([tuple(map(int, row)) for row in csv_rows],
                             [(k, *expected[k]) for k in sorted(expected)])
            s = json.loads(p.stderr)
            self.assertEqual(s["selected"], sum(n for n, _ in expected.values()))
            self.assertEqual(s["runs"] > 0, budget < 65536)
            self.assertEqual(s["merges"], max(0, s["runs"] - 1))

    def test_empty_filter_and_widened_sum(self):
        p = self.invoke("1,-100\n", 16)
        self.assertEqual(p.stdout, "group_id,row_count,total_cents\n")
        p = self.invoke("1,9223372036854775807\n" * 2, 16)
        self.assertIn("1,2,18446744073709551614", p.stdout)

    def test_invalid_input_after_spill_cleans_workspace(self):
        p = self.invoke("1,100\n2,200\nnot a row\n", 16)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("expected group_id,amount_cents", p.stderr)


if __name__ == "__main__":
    unittest.main()
