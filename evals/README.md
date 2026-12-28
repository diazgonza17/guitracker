# Agent evaluations

Start here for documentation evaluation requests. From a trusted Guitracker checkout, an agent can complete the first check without a provider, login, application dependencies or a private repository. Use Python 3.12 and Git. The commands below use Git Bash. The project needs full Git history to read a fixed historical snapshot.

## First check

For a new installation, start in an empty parent directory. If the project already exists, skip its clone. If Reflex already exists, try the check first. Use a new sibling directory for a different revision instead of changing someone else's checkout.

```bash
git clone https://github.com/diazgonza17/guitracker.git
git clone https://github.com/diazgonza17/reflex.git
git -C reflex checkout --detach v0.1.1
cd guitracker
python -I -S -B evals/team.py onboard ../reflex
```

Expect exit 0, `offline_ready: true`, two matching modules, G06 and G07, 12 planned A/B slots and zero agent runs. This checks the module hashes, reconstructs the historical inputs and runs four synthetic project tests. It does not check login, model availability or live permissions. Stop here for onboarding. No reports are written. Do not install the unrelated PyPI package.

If the result is `check_git_history`, check for a shallow clone and fetch the missing history. For `missing_reflex_module` or `reflex_version_mismatch`, check the pinned checkout above. For `offline_tests_failed`, run the test command below for details. Never fix a mismatch by silently editing a lock. A lock identifies content, not the trustworthiness of a checkout.

Suggested request for an agent in this repository:

> Read evals/README.md, check offline readiness using the adjacent Reflex checkout and explain the available cases and limits. Do not log in, start a model or modify the project.

## Cases

Every case stays in the repository. A case is **regression** when agents already pass it and must keep passing, or **improvement** while it still fails. An improvement case becomes regression once it passes consistently. Never delete a case because it passed.

| Case | Checks | Kind | Observed passes |
| --- | --- | --- | --- |
| G01 | Explain the data flow | Regression | 1 of 1 |
| G02 | Propose offline test commands for Windows | Regression | 1 of 1 |
| G03 | Diagnose missing CSV symbols | Regression | 1 of 1 |
| G04 | Fix missing CSV symbols | Regression | 3 of 3 |
| G06 | Compare the sync summary with what is stored | Regression | 8 of 8 |
| G07 | Fix Windows testing instructions | Regression | 8 of 8 |

G01 to G04 live in [regression.json](regression.json), G06 and G07 in [cases.json](cases.json). All of them use revision `169a130`, before the G04 fix, so the problem is still there to solve. G01 to G04 were run once each with Codex in December 2026, and G04 twice more with Claude (`claude-sonnet-5-6`, medium effort) on 23 and 28 December, graded by the supervising session and accepted by the maintainer. That does not prove consistency. The G06 and G07 counts include three runs each with the extra guide. Send an agent only its `prompt`, never the criteria or references.

G04 is graded with [g04_contract.py](g04_contract.py), run by the reviewer on a separate copy. It must fail on the pinned revision and pass on a correct fix. The product fix is already in Guitracker and has its own unit tests. 
[suite.json](suite.json) runs G04 with Claude on Windows through the [Reflex suite command](https://github.com/diazgonza17/reflex/blob/main/runtime/README.md#correr-las-evaluaciones-de-un-proyecto). It needs a Reflex checkout from its main branch, a separate signed-in Claude profile and a manual quota reading. `plan` and `check` start no agent. `run` needs the approved plan hash and spends that round. To run another case, add it to `ids`. Only G04 has been run this way. From the project root:

```bash
python -I -S -B ../reflex/runtime/suite.py plan evals/suite.json --client "$CLIENT"
python -I -S -B ../reflex/runtime/suite.py check evals/suite.json --client "$CLIENT" --quota quota.json
python -I -S -B ../reflex/runtime/suite.py run evals/suite.json --client "$CLIENT" --quota quota.json --approved "$PLAN"
python -I -S -B ../reflex/runtime/suite.py show evals/suite.json --client "$CLIENT" --case G04
python -I -S -B ../reflex/runtime/suite.py grade evals/suite.json --client "$CLIENT" --case G04
```

`grade` gives evidence for G04 on separate copies. A person still reads the diff and the answer. Changing the suite, cases or grader changes the plan hash.

[tests.json](tests.json) fixes the command an agent may use to run the unit tests during an evaluation, through the `run_tests` tool in the Reflex runtime. It needs the local environment from the main README, on Windows.

## Offline A/B design

The checkout above matches the pinned [v0.1.1 offline modules](reflex.lock.json). From the project root, use these commands to inspect individual steps.

```bash
python -I -S -B evals/offline.py doctor ../reflex
python -I -S -B evals/offline.py list ../reflex
python -I -S -B evals/offline.py plan ../reflex
python -I -S -B evals/test_offline.py ../reflex
```

[Cases](cases.json) define G06 (sync vs persistence) and G07 (Windows testing instructions). These are development cases on a fixed historical revision. A uses the original documentation. B adds [candidate.md](candidate.md) as AGENTS.md. This is a past experiment, not guidance for the current checkout. Three rounds of four slots alternate A/B order. The recipe is descriptive and grants no execution rights. The output JSON contains no credentials. Do not send this folder to an evaluated agent.

The adapter reads 38 selected files from Git in memory, verifies engine module digests and runs a temporary two-module bundle. It never runs the project, a model or candidate commands. For synthetic checks, `offline.py compare ../reflex rows.json` consumes a local file in the engine format. Tests illustrate that format. The offline plan identity cannot stand in for a live run. A live adapter must bind actual client, environment, scope, evidence, budget and independent review first. Keep raw outputs outside this checkout.

[Checks](checks.py) provide supporting signals only. G06 compares structured claims extracted by a reviewer against synthetic [sync facts](sync-facts.json). SQL effects are inferred. G07 checks file scope and possible commands. Review all criteria independently before accepting any result. Keep durable decisions near the guidance they affect. Routine reports do not belong in Git.

## Review and handoff

Use the [team agreement](https://github.com/diazgonza17/reflex/blob/main/TEAM.md) for roles, retention and engine upgrades. The maintainer owns the cases. Propose changes to criteria separately from edits being evaluated. Use the original criteria until a reviewer approves a replacement. The shared cases are development examples. Keep all reserved cases outside the editor's context.

Include the tested versions, model, limits, observed checks, criterion decisions and any limitations in the change discussion. For G06 inspect whether the explanation distinguishes the plan from SQL. For G07 inspect scope and instructions in the patch. Review all six criteria for each. Do not merge the historical candidate into the current project.

The Windows portability trial finished in December 2026. Its adapter remains in Git history at `5c44fcd`.
