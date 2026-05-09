#!/usr/bin/env bash
# fake-squeue
# ===========
# Simulates `squeue` for local job status polling.
#
# Real usage Flux HPC will call:
#   squeue --job <JOB_ID> --noheader --format="%T"
# Returns one of: PENDING, RUNNING, COMPLETED, FAILED, CANCELLED
# Exits 0 if the job exists, 1 if not found.

JOBS_DIR="$HOME/flux-jobs"

# Parse --job / -j flag
JOB_ID=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --job=*) JOB_ID="${1#*=}"; shift ;;
    --job|-j) JOB_ID="$2"; shift 2 ;;
    *) shift ;;
  esac
done

if [[ -z "$JOB_ID" ]]; then
  # No job filter — list all jobs (mimics squeue output)
  echo "JOBID    NAME       STATE"
  if [[ -f "$JOBS_DIR/job-log.tsv" ]]; then
    while IFS=$'\t' read -r id name submitted dep script; do
      STATUS="UNKNOWN"
      [[ -f "$JOBS_DIR/${id}.status" ]] && STATUS=$(cat "$JOBS_DIR/${id}.status")
      printf "%-8s %-10s %s\n" "$id" "$name" "$STATUS"
    done < "$JOBS_DIR/job-log.tsv"
  fi
  exit 0
fi

STATUS_FILE="$JOBS_DIR/${JOB_ID}.status"
if [[ ! -f "$STATUS_FILE" ]]; then
  echo "fake-squeue: error: job $JOB_ID not found" >&2
  exit 1
fi

cat "$STATUS_FILE"
exit 0
