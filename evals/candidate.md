# Guitracker navigation

- Provider entry points, retrieval and persistence are in each provider's run_daily.py, fetch.py and sync.py. Follow imports into utils/ for shared behavior.
- For development instructions, compare the relevant README sections with pyproject.toml, requirements*.txt, .github/workflows/tests.yml and the affected tests.
- Start with a scoped search. Read matching definitions and their callers together. Expand to surrounding code, tests or full files when evidence is incomplete or conflicting.
- Reuse unchanged excerpts. After editing, check the changed sections and surrounding context. Verify that unrelated content was preserved.
