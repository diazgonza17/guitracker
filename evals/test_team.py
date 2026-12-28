"""Negative controls for offline onboarding."""
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parent))
import team


@unittest.skipUnless(__name__ == "__main__", "Run test_team.py with a Reflex checkout")
class Team(unittest.TestCase):
    def test_changed_engine(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            for name in json.loads((team.HERE/"reflex.lock.json").read_bytes())["files"]:
                shutil.copyfile(ENGINE/name, path/name)
            team.modules(path)
            (path/"comparison.py").write_text("# changed")
            with self.assertRaisesRegex(ValueError,"reflex_version_mismatch"):
                team.modules(path)
            (path/"comparison.py").unlink()
            with self.assertRaisesRegex(ValueError,"missing_reflex_module"):
                team.modules(path)

    def test_onboard(self):
        result = team.onboard(ENGINE)
        self.assertTrue(result["offline_ready"])
        self.assertEqual(result["live_status"], "not_checked")


if __name__ == "__main__":
    ENGINE = Path(sys.argv[1]).resolve()
    unittest.main(argv=sys.argv[:1])
