#!/usr/bin/env bash
# fake-sbatch
# ============
# Simulates the real `sbatch` command for local pipeline testing.
#
# Real sbatch behaviour this script replicates:
#   - Reads a job script file passed as the final argument
#   - Prints "Submitted batch job <JOB_ID>" to stdout
#   - Accepts (and ignores) common flags: --job-name, --dependency, --output, --ntasks, etc.
#   - Exits 0 on success
#
# Extra behaviour for local testing:
#   - Appends a log entry to ~/flux-jobs/job-log.tsv
#   - Runs the job script in the background, writing output to ~/flux-jobs/<JOB_ID>.out
#   - Writes a status file ~/flux-jobs/<JOB_ID>.status (PENDING → RUNNING → COMPLETED/FAILED)

set -euo pipefail

JOBS_DIR="$HOME/flux-jobs"
mkdir -p "$JOBS_DIR"

# ── Generate a fake job ID (5-digit number, incrementing via a counter file) ──
COUNTER_FILE="$JOBS_DIR/.counter"
if [[ ! -f "$COUNTER_FILE" ]]; then
  echo "10000" > "$COUNTER_FILE"
fi
JOB_ID=$(( $(cat "$COUNTER_FILE") + 1 ))
echo "$JOB_ID" > "$COUNTER_FILE"

# ── Parse arguments ──
# We accept flags but only care about the final positional arg (the script).
JOB_SCRIPT=""
JOB_NAME="flux-job"
DEPENDENCY=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --job-name=*)  JOB_NAME="${1#*=}"; shift ;;
    --job-name)    JOB_NAME="$2"; shift 2 ;;
    --dependency=*)DEPENDENCY="${1#*=}"; shift ;;
    --dependency)  DEPENDENCY="$2"; shift 2 ;;
    --output=*)    shift ;;   # ignore, we write our own output file
    --output)      shift 2 ;;
    --error=*)     shift ;;
    --error)       shift 2 ;;
    --ntasks=*)    shift ;;
    --ntasks)      shift 2 ;;
    --mem=*)       shift ;;
    --mem)         shift 2 ;;
    --time=*)      shift ;;
    --time)        shift 2 ;;
    --partition=*) shift ;;
    --partition)   shift 2 ;;
    --*)           shift ;;   # swallow any other flags
    *)             JOB_SCRIPT="$1"; shift ;;
  esac
done

if [[ -z "$JOB_SCRIPT" ]]; then
  echo "fake-sbatch: error: no job script provided" >&2
  exit 1
fi

if [[ ! -f "$JOB_SCRIPT" ]]; then
  echo "fake-sbatch: error: script not found: $JOB_SCRIPT" >&2
  exit 1
fi

# ── Write initial status ──
STATUS_FILE="$JOBS_DIR/${JOB_ID}.status"
OUT_FILE="$JOBS_DIR/${JOB_ID}.out"
echo "PENDING" > "$STATUS_FILE"

# ── Log the submission ──
SUBMITTED_AT=$(date -Iseconds)
printf "%s\t%s\t%s\t%s\t%s\n" \
  "$JOB_ID" "$JOB_NAME" "$SUBMITTED_AT" "$DEPENDENCY" "$JOB_SCRIPT" \
  >> "$JOBS_DIR/job-log.tsv"

# ── Run the script in the background ──
(
  set +e
  echo "RUNNING" > "$STATUS_FILE"
  bash "$JOB_SCRIPT" > "$OUT_FILE" 2>&1
  EXIT_CODE=$?
  if [[ $EXIT_CODE -eq 0 ]]; then
    echo "COMPLETED" > "$STATUS_FILE"
  else
    echo "FAILED" > "$STATUS_FILE"
  fi
) &

# ── Print the expected sbatch output ──
echo "Submitted batch job $JOB_ID"
exit 0
