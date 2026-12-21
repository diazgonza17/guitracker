# Agent evaluations

Start here for documentation evaluation requests. From a trusted Guitracker checkout, an agent can complete the first check without a provider, login, application dependencies or a private repository. Use Python 3.12 and Git. The commands below use Git Bash. The project needs full Git history to read a fixed historical snapshot.

## First check

For a new installation, start in an empty parent directory. If the project already exists, skip its clone. If Reflex already exists, try the check first. Use a new sibling directory for a different revision instead of changing someone else's checkout.

```bash
git clone https://github.com/diazgonza17/guitracker.git
git clone https://github.com/diazgonza17/reflex.git
git -C reflex checkout --detach 27369567a17bf553d27acd9190d13ac606416d46
cd guitracker
python -I -S -B evals/team.py onboard ../reflex
```

Expect exit 0, `offline_ready: true`, seven matching modules, G06 and G07, 12 planned A/B slots and zero agent runs. This checks both sets of module hashes, reconstructs the historical inputs and runs four synthetic project tests. It does not check login, model availability or live permissions. Stop here for onboarding. No reports are written. Do not install the unrelated PyPI package.

If the result is `check_git_history`, check for a shallow clone and fetch the missing history. For `missing_reflex_module` or `reflex_version_mismatch`, check the pinned checkout above. For `offline_tests_failed`, run the test command below for details. Never fix a mismatch by silently editing a lock. A lock identifies content, not the trustworthiness of a checkout.

Suggested request for an agent in this repository:

> Read evals/README.md, check offline readiness using the adjacent Reflex checkout and explain the available cases and limits. Do not log in, start a model or modify the project.

## Offline A/B design

The checkout above contains both the [v0.1.1 offline modules](reflex.lock.json) and the [experimental runtime modules](trial.lock.json). The v0.1.1 tag alone supports only the offline subset. From the project root, use these commands to inspect individual steps.

```bash
python -I -S -B evals/offline.py doctor ../reflex
python -I -S -B evals/offline.py list ../reflex
python -I -S -B evals/offline.py plan ../reflex
python -I -S -B evals/test_offline.py ../reflex
```

[Cases](cases.json) define G06 (sync vs persistence) and G07 (Windows testing instructions). These are development cases on a fixed historical revision. A uses the original documentation. B adds [candidate.md](candidate.md) as AGENTS.md. This is a past experiment, not guidance for the current checkout. Three rounds of four slots alternate A/B order. The recipe is descriptive and grants no execution rights. The output JSON contains no credentials. Do not send this folder to an evaluated agent.

The adapter reads 38 selected files from Git in memory, verifies engine module digests and runs a temporary two-module bundle. It never runs the project, a model or candidate commands. For synthetic checks, `offline.py compare ../reflex rows.json` consumes a local file in the engine format. Tests illustrate that format. The offline plan identity cannot stand in for a live run. A live adapter must bind actual client, environment, scope, evidence, budget and independent review first. Keep raw outputs outside this checkout.

[Checks](checks.py) provide supporting signals only. G06 compares structured claims extracted by a reviewer against synthetic [sync facts](sync-facts.json). SQL effects are inferred. G07 checks file scope and possible commands. Review all criteria independently before accepting any result. Keep durable decisions near the guidance they affect. Routine reports do not belong in Git.

## Experimental Windows portability check

Only the following optional path needs a trusted native Codex CLI on Windows. Read the [client instructions](https://github.com/diazgonza17/reflex/blob/27369567a17bf553d27acd9190d13ac606416d46/runtime/README.md). Each operator uses their own separate account. Login is interactive. If Codex is missing from PATH, append `--codex` and its trusted absolute Windows executable path. The three commands below are model-free. Checks test native isolation, include a network control, and read account-wide quota only if logged in.

```bash
python -I -S -B evals/trial.py plan ../reflex
python -I -S -B evals/trial.py check ../reflex --case G06
python -I -S -B evals/trial.py check ../reflex --case G07
```

This is a two-case test of portability on the historical A snapshot. It is not an A/B campaign. Read permissions, limits and prompts before approving. A plan is not permission. Only after explicit approval of the exact plan, the supervisor can use the `run` action with one `--case` and `--approve-plan` digest. Retain the returned receipt independently and use `verify` with the case and `--receipt`. Review G06 evidence before passing its receipt to G07. Use one attempt per case. Do not retry by deleting claims.

Each case has 240 seconds and 16 MiB of captured process output. Stop before G07 if G06 reached 300,000 input or 12,000 output tokens or either quota window has less than 20% remaining. Inspect the captures and task criteria manually. A valid receipt does not imply task success.

## Review and handoff

Use the [team agreement](https://github.com/diazgonza17/reflex/blob/main/TEAM.md) for roles, retention and engine upgrades. The maintainer owns the cases. Propose changes to criteria separately from edits being evaluated. Use the original criteria until a reviewer approves a replacement. The shared cases are development examples. Keep all reserved cases outside the editor's context.

On the original Windows machine, with the matching adapter, Reflex modules, historical Git objects, native CLI binary and local evidence, verify a completed run and produce a minimal summary. For example, paste the saved receipt at the hidden prompt. Substitute G07 for G06 when appropriate.

```bash
read -rs -p 'Receipt: ' receipt
printf '%s\n' "$receipt" | python -I -S -B evals/team.py summary ../reflex --case G06
unset receipt
```

This only calls plan and verify. A missing or changed receipt, evidence or client can prevent verification. Investigate locally. Do not rerun to replace a failure. The summary omits the receipt, raw text, account, personal quota and file paths. Review it before sharing. It never posts anything. `agent_runs: 0` counts new runs during verification. `needs_review` means the technical checks allow review. `task_verdict: null` leaves grading to the reviewer.

Include the tested versions, model, limits, observed checks, criterion decisions and any limitations in the change discussion. For G06 inspect whether the explanation distinguishes the plan from SQL. For G07 inspect scope and instructions in the patch. Review all six criteria for each. Do not merge the historical candidate into the current project. A collaborator with a summary alone cannot independently verify the raw evidence. Arrange a private review with the operator if needed.
