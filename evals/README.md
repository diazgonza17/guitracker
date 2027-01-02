# Agent evaluations

Short tasks with known criteria, to check that an agent understands and maintains this project. They use the [common case format of Reflex](https://github.com/diazgonza17/reflex/blob/main/runtime/README.md#formato-de-un-caso), which checks every case before running. Tasks and criteria are in Spanish.

| File | What it has |
| --- | --- |
| [cases/](cases) | One folder per case. `task.md` is what the agent receives. `case.json` says what it measures, how it is graded and what makes it old |
| [suite.json](suite.json) | The model, the fixed revision and the files the agent receives |
| [corridas.json](corridas.json) | Every round, with the result of each case. The only place where a result is recorded |

## Cases

| Case | Before | What the agent does |
| --- | --- | --- |
| [precios-recorrido-datos](cases/precios-recorrido-datos/task.md) | G01 | Explains the data flow |
| [pruebas-comandos-windows](cases/pruebas-comandos-windows/task.md) | G02 | Proposes offline test commands for Windows |
| [csv-simbolos-diagnostico](cases/csv-simbolos-diagnostico/task.md) | G03 | Diagnoses missing CSV symbols |
| [csv-simbolos-correccion](cases/csv-simbolos-correccion/task.md) | G04 | Fixes missing CSV symbols |
| [sync-resumen-persistencia](cases/sync-resumen-persistencia/task.md) | G06 | Compares the sync summary with what is stored |
| [readme-pruebas-windows](cases/readme-pruebas-windows/task.md) | G07 | Fixes the Windows testing instructions |

- A case passes only if it meets every item in `criterios` and nothing in `falla_si`. Any correct wording is valid.
- All cases use revision `169a130`, before the CSV and README fixes, so there is still something to solve. The four that depend on it say so in `vigila.fijo`. The other two watch the code they ask about.
- The agent receives 38 files, without `assets.json` or `evals/`. That revision has no `AGENTS.md` or `CLAUDE.md`.
- `csv-simbolos-correccion` has a [hidden test](cases/csv-simbolos-correccion/prueba-oculta.txt). It fails on the original code and passes with a correct fix. The agent can run the project tests, but never learns that this one exists.
- Never delete a case because it passed. If the task stops making sense, set `estado` to `archivado`. If the task, its criteria or its files change, raise `version`.

## Run and grade

It needs Windows, the local environment from the [main README](../README.md#running-locally), full Git history, and Reflex cloned next to this project on its main branch. From the project root, in Git Bash:

```bash
R=../reflex/runtime
python -I -S -B $R/suite.py news evals/suite.json
python -I -S -B $R/suite.py plan evals/suite.json --client "$CLIENT" --round 11
python -I -S -B $R/suite.py run evals/suite.json --client "$CLIENT" --round 11 --quota quota.json --approved "$PLAN"
```

`news` and `plan` start no agent. Rounds 1 to 10 are used. Each new round and each grading needs the maintainer's approval, a signed-in Claude profile and a quota reading less than 15 minutes old. Then [grade with `review.py`](https://github.com/diazgonza17/reflex/blob/main/runtime/README.md#corregir-una-vuelta), in sessions separate from the supervisor, and record the result in `corridas.json`. Grading takes three sessions, one for the four questions and one for each case that edits files.

## What the rounds say

- Round 10 is the first full round in this format and the first with Claude for every case. Five of six passed. `readme-pruebas-windows` edited the guide well but ended without the report the task asks for. A separate Claude session graded it, and no person has reviewed the grades.
- Every answer in rounds 1 to 9 passed, but that history is uneven. Before round 10, G01 to G03 had run once, and only G04 with Claude.
- Rounds 1 to 7 used Codex and were graded by the supervising session. Do not compare them directly with Claude rounds.
- An additional short guide gave the same quality and 35.6 % more input in December 2026, so the original documentation was kept.

The files of the previous format and of that guide comparison are in Git history, at `11397e6`.
