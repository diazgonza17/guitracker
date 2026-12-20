"""Offline G06/G07 adapter. Does not start agents or run code from the Git snapshot."""
import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
BASE = "169a13066f7abfca686b1a28ee42be0cb6473056"


def normalized(path):
    return path.read_bytes().replace(b"\r\n", b"\n")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def check(ok, code):
    if not ok:
        raise ValueError(code)


def snapshot():
    paths = [".gitignore", "README.md", "pyproject.toml", "requirements.txt",
             "requirements-dev.txt", ".github", "docs", "tests", "utils",
             "yahoo_finance", "twelvedata"]
    def git(*args, data=None):
        return subprocess.run(["git", "--no-replace-objects", "-C", str(ROOT), *args],
                              input=data, capture_output=True, check=True, timeout=30).stdout

    # Read raw Git blobs. git archive may convert line endings on Windows.
    listing = git("ls-tree", "-r", "-z", BASE, "--", *paths).split(b"\0")
    records = []
    for entry in filter(None, listing):
        meta, name = entry.split(b"\t", 1)
        mode, kind, oid = meta.split()
        check(mode in (b"100644", b"100755") and kind == b"blob", "unexpected_type")
        records.append((name.decode("utf8"), oid))
    data = io.BytesIO(git("cat-file", "--batch", data=b"".join(oid+b"\n" for _, oid in records)))
    files = {}
    for name, oid in records:
        actual, kind, size = data.readline().split()
        check(actual == oid and kind == b"blob", "unexpected_blob")
        files[name] = data.read(int(size))
        check(len(files[name]) == int(size) and data.read(1) == b"\n", "invalid_blob")
    check(len(files) == 38 and "README.md" in files and "AGENTS.md" not in files,
          "unexpected_snapshot")
    return files


def build():
    recipe = json.loads(normalized(HERE/"recipe.json"))
    cases = json.loads(normalized(HERE/"cases.json"))
    check(recipe["source"] == BASE and recipe["cases"] == [c["id"] for c in cases]
          == ["G06", "G07"], "case_binding")
    check(all(c["compatible_source_commits"] == [BASE] and c["criteria"] for c in cases),
          "incompatible_case")
    check(recipe["per_round_limits"]["max_runs"] == 4 and
          recipe["per_round_limits"]["automatic_retries"] == 0, "round_limits")
    files = snapshot()
    candidate = normalized(HERE/"candidate.md")
    check(candidate.strip(), "empty_candidate")
    def fingerprint(items):
        return digest(json.dumps({name: digest(data) for name, data in items.items()},
                                 sort_keys=True).encode())
    def contract(*names):
        return fingerprint({n: normalized(HERE/n) for n in names})
    controls = {key: recipe[key] for key in ("provider", "model", "effort")}
    controls.update(client="offline-plan-only", tools="inspect-only-scoped-readme",
                    limits=contract("recipe.json"), environment=fingerprint(files),
                    rubric=contract("cases.json", "checks.py", "sync-facts.json",
                                    "reflex.lock.json", "offline.py"))
    return dict(version=1, sources={"app": BASE}, cases=recipe["cases"],
                variants=[dict(id="A", sha256=fingerprint({})),
                          dict(id="B", sha256=fingerprint({"AGENTS.md": candidate}))],
                repetitions=recipe["repetitions"], max_runs=recipe["max_runs"],
                threshold_pct=recipe["threshold_pct"], controls=controls)


def invoke(engine, action, spec, rows=None):
    lock = json.loads(normalized(HERE/"reflex.lock.json"))
    check(set(lock["files"]) == {"__main__.py", "comparison.py"}, "invalid_lock")
    # Execute only the two verified modules, never unrelated files in a checkout.
    with tempfile.TemporaryDirectory() as temp:
        bundle = Path(temp)/"reflex.pyz"
        with zipfile.ZipFile(bundle, "w") as z:
            for name, expected in lock["files"].items():
                data = normalized(engine/name)
                check(digest(data) == expected, "engine_mismatch")
                z.writestr(name, data)
        args = [sys.executable, "-I", "-S", "-B", str(bundle), action]
        if action != "doctor":
            args.append("-")
        if rows is not None:
            args.append(str(Path(rows).resolve()))
        result = subprocess.run(args, cwd=temp, input=json.dumps(spec).encode(),
                                capture_output=True, timeout=20)
        response = json.loads(result.stdout)
        check(result.returncode == 0, response.get("error", "engine_error"))
        return response


def main(args):
    check(len(args) in (2, 3) and args[0] in ("doctor", "list", "plan", "compare")
          and (args[0] == "compare") == (len(args) == 3), "usage")
    action, engine, *rows = args
    spec = build()
    result = invoke(Path(engine).resolve(), action, spec, *rows)
    if action == "plan":
        result["spec"] = spec
    if action == "doctor":
        result.update(source=BASE, snapshot_files=38, engine_modules_verified=True)
    return result


if __name__ == "__main__":
    try:
        print(json.dumps(main(sys.argv[1:])))
    except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError,
            zipfile.BadZipFile) as exc:
        code = str(exc) if type(exc) is ValueError else "check_local_inputs_and_git_history"
        print(json.dumps(dict(error=code, agent_runs=0)))
        sys.exit(2)
