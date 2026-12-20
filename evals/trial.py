"""Two independent A-only portability trials. No batch action or automatic retry."""
import argparse
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
import offline


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action",choices=("plan","check","run","verify"))
    parser.add_argument("engine",type=Path)
    parser.add_argument("--case",choices=("G06","G07"))
    parser.add_argument("--codex")
    parser.add_argument("--approve-plan")
    parser.add_argument("--receipt")
    args = parser.parse_args()
    if args.action!="plan" and not args.case:
        parser.error("one case required")
    rt = args.engine.resolve()/"runtime"
    lock = json.loads(offline.normalized(HERE/"trial.lock.json"))
    expected = {"trial.py","capture.py","probe.py","quota.py","client.py"}
    offline.check(set(lock["files"])==expected,"unexpected_release")
    for n,v in lock["files"].items():
        offline.check(offline.digest(offline.normalized(rt/n))==v,"runtime_changed")
    # Only load the reviewed source, not cached bytecode or arbitrary project plugins.
    import tempfile
    with tempfile.TemporaryDirectory() as tmp:
        for n,v in lock["files"].items():
            data = offline.normalized(rt/n)
            offline.check(offline.digest(data)==v,"runtime_changed")
            (Path(tmp)/n).write_bytes(data)
        sys.path.insert(0,tmp)
        import trial
        exe = trial.client.executable(args.codex)
        source = offline.build()
        files = offline.snapshot()
        controls = source["controls"]
        offline.check(controls["environment"]=="2556560adb63a19bd1c1da587d14c171b6ddb96f9ac374583f52ed50721d7a9e",
                      "historical_snapshot_changed")
        cases = json.loads(offline.normalized(HERE/"cases.json"))
        tasks = {c["id"]:dict(prompt=c["prompt"],allowed_edits=c["allowed_edits"]) for c in cases}
        binding = dict(source=source,adapter=offline.digest(offline.normalized(Path(__file__))),
                       lock=lock)
        spec = trial.plan("portability-01",files,tasks,controls["model"],controls["effort"],binding,exe)
        if args.action=="plan":
            result = dict(plan=trial.identity(spec),agent_runs=0,execution_authorized=False,
                          cases=spec["order"],limits=spec["limits"],model=spec["model"],
                          effort=spec["effort"],variant="A",source=offline.BASE)
        else:
            result = trial.dispatch(args.action,spec,files,args.case,exe,args.approve_plan,args.receipt)
        print(json.dumps(result))


if __name__=="__main__":
    main()
