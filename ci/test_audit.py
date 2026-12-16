import unittest
from contextlib import redirect_stdout
from datetime import date
from io import StringIO

from audit import audit_exceptions


class AdvisoryExceptions(unittest.TestCase):
    today = date(2026, 12, 15)
    advisory = "RUSTSEC-2026-0543"

    def test_only_unexpired_exceptions_reach_audit(self):
        entry = {"id": self.advisory, "reason": "Requires chrono (expires 2026-12-16)"}
        self.assertEqual(audit_exceptions([], self.today), [])
        with redirect_stdout(StringIO()) as log:
            args = audit_exceptions([entry], self.today)
        self.assertEqual(args, ["--ignore", self.advisory])
        self.assertIn(self.advisory, log.getvalue())
        self.assertIn(entry["reason"], log.getvalue())
        for day in (16, 17):
            with self.assertRaisesRegex(ValueError, "expired"):
                audit_exceptions([entry], date(2026, 12, day))

    def test_rejects_untracked_ignores(self):
        for entry in (
            self.advisory,
            {"id": self.advisory},
            {"crate": "chrono", "reason": "Requires chrono (expires 2026-12-16)"},
            {"id": "RUSTSEC-*", "reason": "Requires chrono (expires 2026-12-16)"},
            {"id": self.advisory, "reason": "   (expires 2026-12-16)"},
            {"id": self.advisory, "reason": "Requires chrono"},
            {"id": self.advisory, "reason": "Requires chrono (expires 2027-02-29)"},
        ):
            with self.subTest(entry=entry), self.assertRaises(ValueError):
                audit_exceptions([entry], self.today)
