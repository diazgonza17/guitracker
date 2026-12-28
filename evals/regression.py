"""Launch one regression case once with Claude, then grade G04. Windows, from a normal checkout.

plan and check start no agent. run needs the approved plan hash and spends the round, even if it
fails: use another --round only with a new authorization. The final decision stays with a person.
"""
import argparse
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import offline

STATE = Path.home()/".reflex"  # Outside AppData, where packaged apps see a private copy.
SETUP = dict(kind="claude", model="claude-sonnet-5-6", effort="medium", min_remaining_pct=20)
SECONDS = 600


def build(args):
    data = json.loads(offline.normalized(HERE/"regression.json"))
    case = {c["id"]: c for c in data["cases"]}[args.case]
    offline.check(offline.BASE in case["compatible_source_commits"], "wrong_snapshot")
    # Only the prompt travels. Criteria and references stay here.
    task = dict(files=offline.snapshot(), prompt=case["prompt"], writable=case["allowed_edits"], cwd=".")
    setting = run_tests.load(HERE/"tests.json", HERE.parent) if task["writable"] else None
    slot = dict(id=args.case, case=args.case, provider="Claude", seconds=SECONDS, budget_seconds=SECONDS)
    contract = dict(source=offline.BASE, adapter=offline.digest(offline.normalized(Path(__file__))),
                    cases=offline.digest(offline.normalized(HERE/"regression.json")),
                    grader=offline.digest(offline.normalized(HERE/"g04_contract.py")),
                    tests=claude_tests.fingerprint(setting) if setting else None, paid_extra=False)
    spec = launch.plan(f"guitracker-{args.case.lower()}-claude-{args.round}", {args.case: task}, [slot],
                       {"Claude": dict(SETUP, client_sha256=launch.file_sha(args.client))}, contract,
                       dict(max_slots=1, provider_seconds=SECONDS, output_bytes=33554432))
    return spec, task, setting


def grade(files, changed, setting):
    """Evidence for G04, on copies the agent never saw. The reviewer still reads diff and answer."""
    import tempfile
    csv, tests, contract = "utils/csv.py", "tests/utils/test_csv.py", "g04_contract.py"
    checker = {contract: (HERE/contract).read_bytes()}
    fixed, own = {csv: changed.get(csv, files[csv])}, {tests: changed.get(tests, files[tests])}
    runs = dict(
        contract_on_original=(checker, [contract]),  # Must fail, or the grader proves nothing.
        contract_on_solution=({**fixed, **checker}, [contract]),
        original_tests_without_xfail=(fixed, ["--runxfail"]),
        full_suite_of_solution=({**fixed, **own}, ["-m", "not integration"]),
        new_tests_on_original_code=(own, [tests]))  # Should fail: the new tests detect the defect.
    result = {}
    for name, (extra, options) in runs.items():
        with tempfile.TemporaryDirectory() as temp:
            tree = launch.materialize(files, Path(temp)/"tree", extra)
            done = run_tests.run([setting["command"][0], "-m", "pytest", *options], setting["seconds"], tree)
        result[name] = dict(exit_code=done["exit_code"], cause=done["cause"],
                            summary=done["text"].strip().splitlines()[-1:])
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "check", "run", "grade"))
    parser.add_argument("engine", type=Path)
    parser.add_argument("--case", required=True, choices=("G01", "G02", "G03", "G04"))
    parser.add_argument("--client", required=True, type=Path)
    parser.add_argument("--round", type=int, default=1)
    parser.add_argument("--profile", type=Path, default=STATE/"claude", help="Separate Claude profile")
    parser.add_argument("--quota", type=Path, help="Output of providers.manual_quota")
    parser.add_argument("--approved")
    parser.add_argument("--receipt")
    args = parser.parse_args()
    global launch, run_tests, claude_tests
    sys.path.insert(0, str(args.engine.resolve()/"runtime"))
    import claude_tests
    import launch
    import run_tests
    spec, task, setting = build(args)
    root = STATE/"launches"
    if args.action == "plan":
        result = dict(sha256=launch.identity(spec), slots=spec["slots"], setups=spec["setups"],
                      contract=spec["contract"], agent_runs=0, authorizes_execution=False)
    elif args.action == "grade":
        offline.check(args.case == "G04", "review_by_hand")
        changed = launch.outbox(spec, args.case, args.receipt, root)
        result = dict(changed=sorted(changed), **grade(task["files"], changed, setting))
    else:
        reading = json.loads(args.quota.read_bytes()) if args.quota else None
        client = (claude_tests.ClaudeWithTests(args.client, args.profile, setting, reading) if setting
                  else launch.providers.Claude(args.client, args.profile, reading))
        result = launch.dispatch(args.action, spec, args.case, task["files"], client, root, args.approved)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
