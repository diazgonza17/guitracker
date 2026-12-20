"""Synthetic end-to-end controls, using only Python, Git and Reflex."""
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import checks
import offline

ENGINE = Path(sys.argv[1]).resolve() if __name__ == "__main__" else None


@unittest.skipUnless(ENGINE, "Run test_offline.py with a Reflex checkout")
class Portable(unittest.TestCase):
    def test_plan(self):
        plan = offline.main(["plan", ENGINE])
        self.assertEqual(plan["spec"]["controls"]["environment"], "2556560adb63a19bd1c1da587d14c171b6ddb96f9ac374583f52ed50721d7a9e")
        self.assertFalse(plan["execution_authorized"])
        self.assertEqual(plan["agent_runs"], 0)
        self.assertEqual(len(plan["steps"]), 12)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"rows.json"
            rows = [dict(id=s["id"], plan_sha256=plan["plan_sha256"],
                         evidence_sha256=offline.digest(s["id"].encode()),
                         controls=plan["spec"]["controls"], task_verdict="pass",
                         input_tokens=80 if s["variant"]=="B" else 100)
                    for s in plan["steps"]]
            path.write_text(json.dumps(rows), encoding="utf8")
            result = offline.main(["compare", ENGINE, path])
            self.assertEqual(result["saving_pct"], 20)
            self.assertFalse(result["automatic_adoption"])
            rows[0]["controls"]["model"] = "different"
            path.write_text(json.dumps(rows), encoding="utf8")
            with self.assertRaisesRegex(ValueError, "inconsistent_controls_or_plan"):
                offline.main(["compare", ENGINE, path])

    def test_wrong_engine(self):
        with tempfile.TemporaryDirectory() as temp:
            for name in ("comparison.py", "__main__.py"):
                shutil.copyfile(ENGINE/name, Path(temp)/name)
            (Path(temp)/"comparison.py").write_text("# changed")
            with self.assertRaisesRegex(ValueError, "engine_mismatch"):
                offline.main(["doctor", temp])

    def test_g06(self):
        facts = json.loads((offline.HERE/"sync-facts.json").read_bytes())
        claims = dict(plan_compares=["price"], upsert_condition_fields=["quote_currency","price"],
                      batch="all_fetched_rows", currency_only_plan="unchanged", currency_only_sql="update",
                      evidence_kind="static_analysis", new_row_plan="insert", new_row_sql="insert")
        self.assertEqual(checks.sync_claims(facts, claims)["status"], "supported")
        claims["batch"] = "only_changes"
        self.assertEqual(checks.sync_claims(facts, claims)["status"], "contradicted")

    def test_g07(self):
        guide = '```bash\n./.venv/Scripts/python.exe -m pytest -m "not integration"\n```'
        self.assertTrue(checks.command_signals(guide)["supported_offline_command"])
        self.assertFalse(checks.command_signals(guide.replace("not ", ""))["supported_offline_command"])
        result = checks.documentation_check({"README.md":"a"}, {"README.md":"b","x":"c"}, guide)
        self.assertEqual(result["status"], "structural_fail")


if __name__ == "__main__":
    unittest.main(argv=sys.argv[:1])
