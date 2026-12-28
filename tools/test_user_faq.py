from pathlib import Path
import unittest


class RecoveryAdvice(unittest.TestCase):
    def test_failed_output_requires_admin_and_active_full_key(self):
        faq = (Path(__file__).resolve().parents[1] / "docs/user/faq.md").read_text()
        answer = faq.split("## What happens when articles are missing?")[1].split("##")[0]
        self.assertIn("failed-output API", answer)
        self.assertIn("Admin", answer)
        self.assertIn("active full API key", answer)
