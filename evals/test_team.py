"""Negative controls for offline onboarding and sharing."""
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parent))
import team


@unittest.skipUnless(__name__ == "__main__", "Run test_team.py with a Reflex checkout")
class Team(unittest.TestCase):
    def test_private_fields(self):
        private = dict(case="G06", status="needs_review", changed=["private-path"], seconds=2,
                       usage=dict(input_tokens=100, extra="private-account"),
                       quota_before="private", prompt="private", receipt="private")
        result = team.redact("G06", private, "a"*64)
        self.assertNotIn("private", json.dumps(result))
        self.assertIsNone(result["usage"]["output_tokens"])
        self.assertIsNone(result["task_verdict"])
        self.assertFalse(result["automatic_adoption"])
        private["usage"]["output_tokens"] = "private"
        with self.assertRaisesRegex(ValueError,"invalid_count"):
            team.redact("G06", private, "a"*64)

    def test_blocked_is_not_a_pass(self):
        record = dict(case="G07", status="blocked", changed=[], seconds=0, usage={})
        self.assertEqual(team.redact("G07", record, "a"*64)["control"],"blocked")
        with self.assertRaisesRegex(ValueError,"unexpected_case"):
            team.redact("G06", record, "a"*64)

    def test_changed_runtime(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            for folder, lock in (("", "reflex.lock.json"), ("runtime","trial.lock.json")):
                (path/folder).mkdir(exist_ok=True)
                for name in json.loads((team.HERE/lock).read_bytes())["files"]:
                    shutil.copyfile(ENGINE/folder/name, path/folder/name)
            team.modules(path)
            (path/"runtime"/"client.py").write_text("# changed")
            with self.assertRaisesRegex(ValueError,"reflex_version_mismatch"):
                team.modules(path)
            (path/"runtime"/"client.py").unlink()
            with self.assertRaisesRegex(ValueError,"missing_reflex_module"):
                team.modules(path)

    def test_only_plan_verify(self):
        def reply(*args, **kwargs):
            data = (dict(plan="a"*64) if args[0][5]=="plan" else
                    dict(case="G06",status="needs_review",changed=[],seconds=1,usage={}))
            return team.subprocess.CompletedProcess(args, 0, json.dumps(data))
        with patch.object(team.subprocess,"run",side_effect=reply) as run:
            team.share(ENGINE,"G06","f"*64,None)
            self.assertEqual([c.args[0][5] for c in run.call_args_list],["plan","verify"])
        with patch.object(team.subprocess,"run",return_value=team.subprocess.CompletedProcess([],2)):
            with self.assertRaisesRegex(ValueError,"verification_failed"):
                team.share(ENGINE,"G06","a"*64,None)


if __name__ == "__main__":
    ENGINE = Path(sys.argv[1]).resolve()
    unittest.main(argv=sys.argv[:1])
