"""Offline onboarding. Never starts a provider."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import offline

REFLEX = "06de30bb837af70aa79f59ee76fefc5d3907f383"
SNAPSHOT = "2556560adb63a19bd1c1da587d14c171b6ddb96f9ac374583f52ed50721d7a9e"
CASES = ("G06", "G07")


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def modules(engine):
    expected = json.loads(offline.normalized(HERE/"reflex.lock.json"))["files"]
    require(set(expected) == {"__main__.py", "comparison.py"}, "invalid_lock")
    for name, digest in expected.items():
        path = engine/name
        require(path.is_file(), "missing_reflex_module")
        require(offline.digest(offline.normalized(path)) == digest, "reflex_version_mismatch")


def onboard(engine):
    modules(engine)
    try:
        plan = offline.main(["plan", engine])
    except subprocess.CalledProcessError:
        raise ValueError("check_git_history") from None
    require(plan["spec"]["controls"]["environment"] == SNAPSHOT, "wrong_snapshot")
    require(plan["agent_runs"] == 0 and plan["execution_authorized"] is False
            and tuple(plan["spec"]["cases"]) == CASES and len(plan["steps"]) == 12,
            "unexpected_plan")
    tests = subprocess.run([sys.executable, "-I", "-S", "-B", str(HERE/"test_offline.py"),
                            str(engine)], cwd=HERE.parent, capture_output=True, timeout=60)
    require(tests.returncode == 0, "offline_tests_failed")
    return dict(offline_ready=True, pinned_modules_verified=2, recommended_reflex=REFLEX,
                cases=CASES, historical_source=offline.BASE, planned_ab_slots=12,
                offline_plan=plan["plan_sha256"], live_status="not_checked")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["onboard"])
    parser.add_argument("engine", type=Path)
    args = parser.parse_args()
    try:
        require(sys.version_info[:2] == (3,12), "use_python_312")
        result = onboard(args.engine.resolve())
    except (ValueError, TypeError, OSError, subprocess.SubprocessError, KeyError) as exc:
        error = str(exc) if type(exc) is ValueError and re.fullmatch("[a-z_0-9]+", str(exc)) else "invalid_inputs"
        print(json.dumps(dict(error=error, agent_runs=0)))
        sys.exit(2)
    print(json.dumps(dict(agent_runs=0, **result)))
