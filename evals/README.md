# Offline documentation evaluations

Use Python 3.12, Git with the project history and a separate checkout of [Reflex](https://github.com/diazgonza17/reflex/tree/v0.1.1) at the revision in [reflex.lock.json](reflex.lock.json). Only the optional evaluations require Reflex. Do not install a similarly named PyPI package. From the project root in Git Bash, replace the last argument with the local engine path as needed.

```bash
# Once, if the sibling checkout does not already exist
git clone --branch v0.1.1 --depth 1 https://github.com/diazgonza17/reflex.git ../reflex
python -I -S -B evals/offline.py doctor ../reflex
python -I -S -B evals/offline.py list ../reflex
python -I -S -B evals/offline.py plan ../reflex
python -I -S -B evals/test_offline.py ../reflex
```

[Cases](cases.json) define G06 (sync vs persistence) and G07 (Windows testing instructions). These are development cases on a fixed historical revision. A uses the original documentation. B adds [candidate.md](candidate.md) as AGENTS.md. This is a past experiment, not guidance for the current checkout. Three rounds of four slots alternate A/B order. The recipe is descriptive and grants no execution rights. The output JSON contains no credentials. Do not send this folder to an evaluated agent.

The adapter reads 38 selected files from Git in memory, verifies engine module digests and runs a temporary two-module bundle. It never runs the project, a model or candidate commands. For synthetic checks, `offline.py compare ../reflex rows.json` consumes a local file in the engine format. Tests illustrate that format. The offline plan identity cannot stand in for a live run. A live adapter must bind actual client, environment, scope, evidence, budget and independent review first. Keep raw outputs outside this checkout.

[Checks](checks.py) provide supporting signals only. G06 compares structured claims extracted by a reviewer against synthetic [sync facts](sync-facts.json). SQL effects are inferred. G07 checks file scope and possible commands. Review all criteria independently before accepting any result. Keep durable decisions near the guidance they affect. Routine reports do not belong in Git.
