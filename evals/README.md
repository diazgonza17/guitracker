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

## Experimental Windows portability check

The offline commands above still use v0.1.1. The runtime checkout at `2736956` also contains those exact offline modules. For the separate Windows trial adapter, use the [Reflex runtime](https://github.com/diazgonza17/reflex/tree/27369567a17bf553d27acd9190d13ac606416d46/runtime) pinned in [trial.lock.json](trial.lock.json), in a separate checkout if necessary. Trusted Python 3.12 and the native Codex CLI are required. Both commands below are model-free. The check tests native isolation, includes a network control, and reads account-wide quota only if logged in.

```bash
python -I -S -B evals/trial.py plan ../reflex
python -I -S -B evals/trial.py check ../reflex --case G06
python -I -S -B evals/trial.py check ../reflex --case G07
```

This is a two-case test of portability on the historical A snapshot. It is not an A/B campaign. Read permissions, limits and prompts before approving. A plan is not permission. Only after explicit approval of the exact plan, the supervisor can use the `run` action with one `--case` and `--approve-plan` digest. Retain the returned receipt independently and use `verify` with the case and `--receipt`. Review G06 evidence before passing its receipt to G07. Use one attempt per case. Do not retry by deleting claims.

Each case has 240 seconds and 16 MiB of captured process output. Stop before G07 if G06 reached 300,000 input or 12,000 output tokens or either quota window has less than 20% remaining. Inspect the captures and task criteria manually. A valid receipt does not imply task success.
