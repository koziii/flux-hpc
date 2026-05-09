// src/job-runner.js
// JobRunner — core of Flux HPC
// Takes a pipeline step, writes it to the cluster, submits it via sbatch,
// polls squeue until terminal, and returns the result.

import { db } from './db.js';

/**
 * @typedef {Object} PipelineStep
 * @property {string} name           - Human-readable step name (used as --job-name)
 * @property {string} script         - Full contents of the SLURM batch script
 * @property {string[]} [dependsOn]  - SLURM job IDs this step must wait for (afterok)
 * @property {string} [remotePath]   - Override the remote script path (default: /tmp/flux-<n>.sh)
 * @property {string} [pipelineRunId] - UUID of the parent pipeline run (for persistence)
 */

/**
 * @typedef {Object} JobResult
 * @property {string}  jobId    - SLURM job ID assigned at submission
 * @property {string}  status   - Final status: "COMPLETED" | "FAILED" | "CANCELLED" | "TIMEOUT"
 * @property {string}  output   - Contents of the job's stdout file
 * @property {number}  elapsed  - Wall-clock ms from submission to terminal state
 */

const TERMINAL_STATES = new Set(["COMPLETED", "FAILED", "CANCELLED", "TIMEOUT"]);

export class JobRunner {
  /**
   * @param {import('./ssh').SSHConnection} ssh  - Connected SSHConnection instance
   * @param {object}  [opts]
   * @param {number}  [opts.pollIntervalMs=3000]  - How often to poll squeue
   * @param {number}  [opts.timeoutMs=3_600_000]  - Give up after 1 hour by default
   * @param {string}  [opts.sbatch="sbatch"]       - Command name (use "fake-sbatch" for local testing)
   * @param {string}  [opts.squeue="squeue"]       - Command name (use "fake-squeue" for local testing)
   * @param {string}  [opts.jobsDir="~/flux-jobs"] - Where job .out files are written
   */
  constructor(ssh, opts = {}) {
    this._ssh            = ssh;
    this._pollIntervalMs = opts.pollIntervalMs ?? 3_000;
    this._timeoutMs      = opts.timeoutMs      ?? 3_600_000;
    this._sbatch         = opts.sbatch         ?? "sbatch";
    this._squeue         = opts.squeue         ?? "squeue";
    this._jobsDir        = opts.jobsDir        ?? "~/flux-jobs";
  }

  /**
   * Submit a pipeline step and wait for it to finish.
   *
   * @param {PipelineStep} step
   * @returns {Promise<JobResult>}
   */
  async run(step) {
    const start = Date.now();

    // ── 1. Write script to remote ──────────────────────────────────────────
    const safeName   = step.name.replace(/[^a-zA-Z0-9_-]/g, "_");
    const remotePath = step.remotePath ?? `/tmp/flux-${safeName}-${Date.now()}.sh`;
    await this._ssh.writeFile(remotePath, step.script);

    // ── 2. Build sbatch command ────────────────────────────────────────────
    const depFlag = step.dependsOn?.length
      ? `--dependency=afterok:${step.dependsOn.join(":")}`
      : "";

    const cmd = [
      this._sbatch,
      `--job-name=${safeName}`,
      `--output=${this._jobsDir}/%j.out`,
      depFlag,
      remotePath,
    ]
      .filter(Boolean)
      .join(" ");

    // ── 3. Submit ──────────────────────────────────────────────────────────
    const submit = await this._ssh.runCommand(cmd);
    if (submit.code !== 0) {
      throw new Error(
        `sbatch failed (exit ${submit.code}): ${submit.stderr || submit.stdout}`
      );
    }

    const match = submit.stdout.match(/Submitted batch job (\d+)/);
    if (!match) {
      throw new Error(`Unexpected sbatch output: "${submit.stdout}"`);
    }
    const jobId = match[1];

    // ── 4. Persist job record ──────────────────────────────────────────────
    if (step.pipelineRunId) {
      db.createJob({
        id:             jobId,
        pipelineRunId:  step.pipelineRunId,
        stepName:       step.name,
        scriptPath:     remotePath,
      });
    }

    // ── 5. Poll until terminal ─────────────────────────────────────────────
    const status = await this._poll(jobId, start, step.pipelineRunId);

    // ── 6. Fetch output ────────────────────────────────────────────────────
    const cat = await this._ssh.runCommand(
      `cat ${this._jobsDir}/${jobId}.out 2>/dev/null || true`
    );

    // ── 7. Persist final status + output ──────────────────────────────────
    if (step.pipelineRunId) {
      db.updateJobStatus(jobId, status, { output: cat.stdout });
    }

    return {
      jobId,
      status,
      output:  cat.stdout,
      elapsed: Date.now() - start,
    };
  }

  // ── Private ───────────────────────────────────────────────────────────────

  async _poll(jobId, startMs, pipelineRunId) {
    const squeueCmd =
      `${this._squeue} --job ${jobId} --noheader --format="%T" 2>/dev/null` +
      ` || cat ${this._jobsDir}/${jobId}.status 2>/dev/null` +
      ` || echo UNKNOWN`;

    let lastStatus = null;

    while (true) {
      await sleep(this._pollIntervalMs);

      if (Date.now() - startMs > this._timeoutMs) {
        if (pipelineRunId) db.updateJobStatus(jobId, 'TIMEOUT');
        throw new Error(`Job ${jobId} timed out after ${this._timeoutMs / 1000}s`);
      }

      const { stdout } = await this._ssh.runCommand(squeueCmd);
      const status = stdout.trim().toUpperCase();

      // Persist intermediate status changes (e.g. PENDING → RUNNING)
      if (status !== lastStatus && pipelineRunId) {
        db.updateJobStatus(jobId, status);
        lastStatus = status;
      }

      if (TERMINAL_STATES.has(status)) return status;
    }
  }
}

function sleep(ms) {
  return new Promise((res) => setTimeout(res, ms));
}
