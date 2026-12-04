import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

import brand_halts
from brand_halts import HALTED_EXIT_CODE, active_halt, main, prune_expired, set_halt

TODAY = date(2026, 12, 5)


class BrandHaltsTests(unittest.TestCase):
    def test_set_halt_records_resume_date_and_reason(self):
        halts = set_halt({}, "aspose-cloud", 14, "  Content work  ", TODAY)
        self.assertEqual(
            halts,
            {"aspose-cloud": {"resume_on": "2026-12-19", "reason": "Content work"}},
        )

    def test_halt_is_active_until_resume_date(self):
        halts = set_halt({}, "aspose-cloud", 2, "work", TODAY)
        self.assertIsNotNone(active_halt(halts, "aspose-cloud", TODAY))
        self.assertIsNotNone(active_halt(halts, "aspose-cloud", date(2026, 12, 6)))
        self.assertIsNone(active_halt(halts, "aspose-cloud", date(2026, 12, 7)))
        self.assertIsNone(active_halt(halts, "aspose", TODAY))

    def test_zero_days_lifts_halt_without_reason(self):
        halts = set_halt({}, "aspose-cloud", 5, "work", TODAY)
        self.assertEqual(set_halt(halts, "aspose-cloud", 0, "", TODAY), {})

    def test_reason_required_when_halting(self):
        with self.assertRaises(ValueError):
            set_halt({}, "aspose-cloud", 5, "   ", TODAY)

    def test_rejects_bad_days_and_brand(self):
        with self.assertRaises(ValueError):
            set_halt({}, "aspose-cloud", -1, "work", TODAY)
        with self.assertRaises(ValueError):
            set_halt({}, "aspose-cloud", 366, "work", TODAY)
        with self.assertRaises(ValueError):
            set_halt({}, "not-a-brand", 5, "work", TODAY)

    def test_setting_a_halt_prunes_expired_entries(self):
        halts = {
            "aspose": {"resume_on": "2026-12-01", "reason": "old"},
            "conholdate": {"resume_on": "2026-12-31", "reason": "still on"},
        }
        updated = set_halt(halts, "aspose-cloud", 3, "work", TODAY)
        self.assertEqual(set(updated), {"conholdate", "aspose-cloud"})
        self.assertEqual(set(prune_expired(halts, TODAY)), {"conholdate"})

    def test_cli_set_then_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "brand_halts.json"
            path.write_text("{}\n", encoding="utf-8")
            with mock.patch.object(brand_halts, "today_utc", return_value=TODAY):
                self.assertEqual(
                    main(["--file", str(path), "set", "--brand", "aspose-cloud", "--days", "3", "--reason", "work"]),
                    0,
                )
                self.assertEqual(main(["--file", str(path), "check", "--brand", "aspose-cloud"]), HALTED_EXIT_CODE)
                self.assertEqual(main(["--file", str(path), "check", "--brand", "aspose"]), 0)
                self.assertEqual(
                    main(["--file", str(path), "set", "--brand", "aspose-cloud", "--days", "0"]), 0
                )
                self.assertEqual(main(["--file", str(path), "check", "--brand", "aspose-cloud"]), 0)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), {})

    def test_cli_rejects_non_numeric_days(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "brand_halts.json"
            self.assertEqual(
                main(["--file", str(path), "set", "--brand", "aspose-cloud", "--days", "two", "--reason", "x"]), 1
            )
            self.assertFalse(path.exists())


if __name__ == "__main__":
    unittest.main()
