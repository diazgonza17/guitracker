"""Offline onboarding and minimal review summaries. Never starts a provider."""
import argparse
import json
import math
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import offline

REFLEX = "27369567a17bf553d27acd9190d13ac606416d46"
SNAPSHOT = "2556560adb63a19bd1c1da587d14c171b6ddb96f9ac374583f52ed50721d7a9e"
CASES = ("G06", "G07")


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def modules(engine):
    for lock, folder, names in (
        ("reflex.lock.json", engine, {"__main__.py", "comparison.py"}),
        ("trial.lock.json", engine/"runtime",
         {"trial.py", "capture.py", "probe.py", "quota.py", "client.py"}),
    ):
        expected = json.loads(offline.normalized(HERE/lock))["files"]
        require(set(expected) == names, "invalid_lock")
        for name, digest in expected.items():
            path = folder/name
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
    return dict(offline_ready=True, pinned_modules_verified=7, recommended_reflex=REFLEX,
                cases=CASES, historical_source=offline.BASE, planned_ab_slots=12,
                offline_plan=plan["plan_sha256"], live_status="not_checked")


def redact(case, result, plan):
    # Never pass through arbitrary text, prompts, account data or filenames.
    require(case in CASES and result["case"] == case, "unexpected_case")
    require(result["status"] in ("needs_review", "blocked"), "invalid_status")
    require(re.fullmatch("[0-9a-f]{64}", plan), "invalid_plan")
    elapsed = result["seconds"]
    require(type(elapsed) in (int,float) and math.isfinite(elapsed) and elapsed >= 0, "invalid_time")
    metrics = {}
    for key in ("input_tokens", "cached_input_tokens", "output_tokens"):
        count = result["usage"].get(key)
        require(count is None or (type(count) is int and count >= 0), "invalid_count")
        metrics[key] = count
    return dict(case=case, plan=plan, variant="A", control=result["status"],
                changed_count=len(result["changed"]), seconds=round(elapsed, 2),
                usage=metrics, task_verdict=None, automatic_adoption=False)


def share(engine, case, receipt, codex):
    require(re.fullmatch("[0-9a-f]{64}", receipt), "invalid_receipt")
    modules(engine)
    def local(action, *args):
        cmd = [sys.executable, "-I", "-S", "-B", str(HERE/"trial.py"), action, str(engine), *args]
        if codex:
            cmd.extend(["--codex", codex])
        p = subprocess.run(cmd, capture_output=True, timeout=60)
        require(p.returncode == 0, "verification_failed")
        return json.loads(p.stdout)
    plan = local("plan")["plan"]
    result = local("verify", "--case", case, "--receipt", receipt)
    return redact(case, result, plan)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["onboard", "summary"])
    parser.add_argument("engine", type=Path)
    parser.add_argument("--case", choices=CASES)
    parser.add_argument("--codex")
    args = parser.parse_args()
    try:
        require(sys.version_info[:2] == (3,12), "use_python_312")
        if args.action == "summary":
            require(args.case, "case_required")
            result = share(args.engine.resolve(), args.case, sys.stdin.readline().strip(), args.codex)
        else:
            result = onboard(args.engine.resolve())
    except (ValueError, TypeError, OSError, subprocess.SubprocessError, KeyError) as exc:
        error = str(exc) if type(exc) is ValueError and re.fullmatch("[a-z_0-9]+", str(exc)) else "invalid_inputs"
        print(json.dumps(dict(error=error, agent_runs=0)))
        sys.exit(2)
    print(json.dumps(dict(agent_runs=0, **result)))
