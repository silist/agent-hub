#!/usr/bin/env bash
set -u

PROMPT_FILE=".agent-prompt.md"
RAW_STREAM_FILE=".agent-stream-${AGENT_RUN_ID}.jsonl"
DONE_FILE="${AGENT_DONE_FILE:?AGENT_DONE_FILE required}"
EXTRACTED_SID=""
EXIT_CODE=0

echo "=========================================="
echo "[agent-worker] Task: ${AGENT_TASK_ID} | Run: ${AGENT_RUN_ID}"
echo "[agent-worker] Command: ${AGENT_CMD} | Parser: ${AGENT_SESSION_PARSER:-none}"
echo "[agent-worker] Branch: ${AGENT_WORK_BRANCH} (base: ${AGENT_BASE_BRANCH})"
echo "=========================================="

ARGS_EXPANDED="${AGENT_BASE_ARGS//\~/$HOME}"
# shellcheck disable=SC2206
BASE_ARR=(${ARGS_EXPANDED})

RESUME_ARGS=()
if [ "${AGENT_RESUME:-0}" = "1" ] && [ -n "${AGENT_RESUME_FLAG:-}" ] && [ -n "${AGENT_SESSION_ID:-}" ]; then
  RESUME_ARGS=("${AGENT_RESUME_FLAG}" "${AGENT_SESSION_ID}")
  echo "[agent-worker] Resuming session: ${AGENT_SESSION_ID}"
fi

PROMPT_ARGS=()
if [ -n "${AGENT_PROMPT_FLAG:-}" ]; then
  PROMPT_ARGS=("${AGENT_PROMPT_FLAG}" "$(cat "${PROMPT_FILE}")")
else
  PROMPT_ARGS=("$(cat "${PROMPT_FILE}")")
fi

if [ "${AGENT_SESSION_PARSER:-none}" = "claude_stream_json" ]; then
  "${AGENT_CMD}" "${BASE_ARR[@]}" "${RESUME_ARGS[@]}" "${PROMPT_ARGS[@]}" \
    | tee "${RAW_STREAM_FILE}" \
    | python3 -u -c '
import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        obj = json.loads(line)
        if obj.get("type") == "assistant":
            for blk in obj.get("message", {}).get("content", []):
                btype = blk.get("type")
                if btype == "text":
                    print(blk.get("text", ""), flush=True)
                elif btype == "tool_use":
                    name = blk.get("name", "tool")
                    inp = blk.get("input") or {}
                    hint = inp.get("command") or inp.get("file_path") or inp.get("path") or inp.get("pattern") or ""
                    if isinstance(hint, str) and len(hint) > 120:
                        hint = hint[:120] + "..."
                    print(f"[tool] {name}: {hint}" if hint else f"[tool] {name}", flush=True)
        elif obj.get("type") == "result":
            print("\n[result]", obj.get("result", ""), flush=True)
    except Exception:
        print(line, flush=True)
'
  EXIT_CODE=${PIPESTATUS[0]}

  if [ -f "${RAW_STREAM_FILE}" ]; then
    EXTRACTED_SID=$(python3 -c '
import json, sys
sid = ""
with open(sys.argv[1], "r", encoding="utf-8", errors="ignore") as f:
    for line in f:
        try:
            obj = json.loads(line)
            if obj.get("session_id"):
                sid = obj["session_id"]
        except Exception:
            pass
print(sid)
' "${RAW_STREAM_FILE}")
  fi
else
  "${AGENT_CMD}" "${BASE_ARR[@]}" "${RESUME_ARGS[@]}" "${PROMPT_ARGS[@]}"
  EXIT_CODE=$?
fi

if [ "${EXIT_CODE}" -eq 0 ] && [ -n "${AGENT_VERIFY_CMD:-}" ]; then
  echo "[agent-worker] Running verify_cmd: ${AGENT_VERIFY_CMD}"
  bash -lc "${AGENT_VERIFY_CMD}"
  EXIT_CODE=$?
fi

LATEST_COMMIT=$(git rev-parse HEAD 2>/dev/null || echo "")
DIFF_SUMMARY=$(git diff --stat "${AGENT_BASE_BRANCH}...HEAD" 2>/dev/null || echo "")

if [ "${EXIT_CODE}" -eq 0 ] && [ -n "${AGENT_WORK_BRANCH:-}" ]; then
  git push -u origin "${AGENT_WORK_BRANCH}" 2>&1 || true
fi

if [ -z "${EXTRACTED_SID}" ] && [ -n "${AGENT_SESSION_ID:-}" ]; then
  EXTRACTED_SID="${AGENT_SESSION_ID}"
fi

python3 - "${DONE_FILE}" "${EXIT_CODE}" "${EXTRACTED_SID}" "${LATEST_COMMIT}" "${DIFF_SUMMARY}" << 'PYEOF'
import json, sys
done_file, exit_code, sid, commit, diff_summary = sys.argv[1:6]
data = {
    "exit_code": int(exit_code),
    "executor_session_id": sid if sid else None,
    "latest_commit": commit if commit else None,
    "diff_summary": diff_summary if diff_summary else None,
}
with open(done_file, "w", encoding="utf-8") as f:
    json.dump(data, f, ensure_ascii=False, indent=2)
PYEOF

echo "[agent-worker] Finished (exit_code=${EXIT_CODE}, session_id=${EXTRACTED_SID:-none})"
if [ -n "${EXTRACTED_SID}" ] && [ -n "${AGENT_RESUME_FLAG:-}" ]; then
  INTERACTIVE_ARGS=()
  SKIP_NEXT=0
  for arg in "${BASE_ARR[@]}"; do
    if [ "${SKIP_NEXT}" -eq 1 ]; then
      SKIP_NEXT=0
      continue
    fi
    case "${arg}" in
      --output-format|--input-format)
        SKIP_NEXT=1
        ;;
      --verbose|-p|--print)
        ;;
      *)
        INTERACTIVE_ARGS+=("${arg}")
        ;;
    esac
  done
  echo "[agent-worker] Interactive takeover: cd '$(pwd)' && ${AGENT_CMD} ${INTERACTIVE_ARGS[*]} ${AGENT_RESUME_FLAG} ${EXTRACTED_SID}"
fi
