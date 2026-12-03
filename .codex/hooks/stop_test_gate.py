#!/usr/bin/env python3
import json
import os
import subprocess
import sys

def has_code_changes(cwd: str) -> bool:
    res = subprocess.run(
        ["git", "status", "--porcelain"],
        cwd=cwd, capture_output=True, text=True, check=False
    )
    for line in res.stdout.splitlines():
        if len(line) < 4:
            continue
        path = line[3:].strip().strip('"')
        if " -> " in path:
            path = path.split(" -> ", 1)[1]
        if (
            path.endswith(".md")
            or path.startswith("docs/")
            or path.startswith(".codex/")
            or path.startswith(".v2_runner/")
            or path == ".gitignore"
        ):
            continue
        return True
    return False

def main() -> None:
    try:
        payload = json.load(sys.stdin)
    except Exception:
        print(json.dumps({"continue": True}))
        sys.exit(0)

    cwd = payload.get("cwd") or os.getcwd()
    # Tranh lap vo tan: neu Codex da tu sua 1 vong roi thi tra quyen lai cho ban
    if payload.get("stop_hook_active"):
        print(json.dumps({
            "continue": True,
            "systemMessage": "Stop hook da chay 1 vong tu sua; dung lai de ban kiem tra."
        }))
        sys.exit(0)

    if not has_code_changes(cwd):
        print(json.dumps({"continue": True}))
        sys.exit(0)

    suite = os.path.join(cwd, "scripts", "run_regression_suite.sh")
    if not os.path.isfile(suite):
        print(json.dumps({"continue": True}))
        sys.exit(0)

    test_res = subprocess.run(
        ["bash", suite],
        cwd=cwd, capture_output=True, text=True, check=False
    )
    if test_res.returncode != 0:
        combined = (test_res.stdout + "\n" + test_res.stderr).strip().splitlines()
        tail = "\n".join(combined[-35:])
        print(json.dumps({
            "decision": "block",
            "reason": f"Regression suite FAILED. Hay doc loi ben duoi va sua code truoc khi dung:\n\n{tail}"
        }))
        sys.exit(0)

    # Test PASS -> luu san patch de dua cho Antigravity QA neu la task lon
    os.makedirs(os.path.join(cwd, ".v2_runner"), exist_ok=True)
    diff_res = subprocess.run(["git", "diff"], cwd=cwd, capture_output=True, text=True, check=False)
    with open(os.path.join(cwd, ".v2_runner", "latest_changes.patch"), "w", encoding="utf-8") as f:
        f.write(diff_res.stdout)

    print(json.dumps({
        "continue": True,
        "systemMessage": "Regression suite PASSED (41+ tests). Diff da luu tai .v2_runner/latest_changes.patch (chi can goi Antigravity QA neu vua xong Phase hoac sua logic loi)."
    }))

if __name__ == "__main__":
    main()
