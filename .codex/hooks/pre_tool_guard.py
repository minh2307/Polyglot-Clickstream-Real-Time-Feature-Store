#!/usr/bin/env python3
import json
import re
import sys

BLOCKED_PATTERNS = [
    (r"\bdocker\s+(system|volume|image|container)\s+prune\b", "Chan lenh docker prune de bao ve cache va du lieu."),
    (r"/var/(lib|snap)/docker", "Cam thao tac truc tiep vao thu muc luu tru Docker."),
    (r"\b(systemctl|service)\s+.*docker\b|\baa-(complain|disable|enforce)\b", "Cam thay doi cau hinh Docker daemon/AppArmor da chot o Round B.4."),
    (r"\bgit\s+(push|tag)\b", "Codex khong duoc tu y git push hoac tao git tag."),
]

def main() -> None:
    try:
        payload = json.load(sys.stdin)
    except Exception:
        sys.exit(0)

    cmd = (payload.get("tool_input") or {}).get("command", "")
    if not cmd:
        sys.exit(0)

    for pattern, reason in BLOCKED_PATTERNS:
        if re.search(pattern, cmd):
            out = {
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "permissionDecision": "deny",
                    "permissionDecisionReason": f"[Repo Guard] {reason}",
                }
            }
            print(json.dumps(out))
            sys.exit(0)

if __name__ == "__main__":
    main()
