// src/recovery.js
// Flux HPC — Startup recovery
//
// On process restart, any jobs that were RUNNING or PENDING in the DB were
// left mid-flight on the cluster. This module finds them, reattaches a poller
// to each one, and updates the DB (and parent pipeline run) when they settle.
//
// Usage — call once after the SSH connection is established, before starting
// the HTTP server:
//
//   import { recoverInFlightJobs } from './recovery.js';
//   await recoverInFlightJobs(runner);
//   app.listen(3000);
//
// recoverInFlightJobs resolves as soon as every poller has been *started* —
// it does not wait for the jobs to finish. Recovery runs in the background
// so it never blocks server startup.

import { db } from './db.js';

/**
 * Find all incomplete jobs in the DB and reattach pollers for them.
 * Returns once all pollers are launched (not once they finish).
 *
 * @param {import('./job-runner.js').JobRunner} runner
 * @returns {Promise<{ recovered: number, jobIds: string[] }>}
 */
export async function recoverInFlightJobs(runner) {
  const incomplete = db.getIncompleteJobs();

  if (incomplete.length === 0) {
    console.log('[recovery] No in-flight jobs found.');
    return { recovered: 0, jobIds: [] };
  }

  console.log(`[recovery] Found ${incomplete.length} in-flight job(s) — reattaching pollers.`);

  for (const job of incomplete) {
    // Fire-and-forget — each recovery runs independently in the background
    recoverJob(runner, job).catch((err) => {
      console.error(`[recovery] Job ${job.id} recovery failed:`, err.message);
      // Mark the job terminal so it doesn't get re-recovered on the next restart
      db.updateJobStatus(job.id, 'FAILED', { output: `Recovery error: ${err.message}` });
      maybeFinalisePipelineRun(job.pipeline_run_id);
    });
  }

  const jobIds = incomplete.map(j => j.id);
  console.log(`[recovery] Pollers started for: ${jobIds.join(', ')}`);
  return { recovered: incomplete.length, jobIds };
}

// ── Internal ──────────────────────────────────────────────────────────────────

/**
 * Resume monitoring a single job that was left mid-flight.
 * Equivalent to the poll+fetch+persist tail of JobRunner.run(), but without
 * the write-script and sbatch submission steps.
 *
 * @param {import('./job-runner.js').JobRunner} runner
 * @param {{ id: string, pipeline_run_id: string, step_name: string }} job
 */
async function recoverJob(runner, job) {
  console.log(`[recovery] Resuming poller for job ${job.id} (step: "${job.step_name}")`);

  // _poll is the same loop used during normal submission — reuse it directly.
  // We pass Date.now() as the startMs so the timeout is measured from restart,
  // not from the original submission time (which could be hours ago).
  const status = await runner._poll(job.id, Date.now(), job.pipeline_run_id);

  // Fetch output now that the job is terminal
  const cat = await runner._ssh.runCommand(
    `cat ${runner._jobsDir}/${job.id}.out 2>/dev/null || true`
  );

  db.updateJobStatus(job.id, status, { output: cat.stdout });
  console.log(`[recovery] Job ${job.id} settled: ${status}`);

  maybeFinalisePipelineRun(job.pipeline_run_id);
}

/**
 * Check whether all jobs in a pipeline run have reached a terminal state
 * and, if so, update the pipeline run's own status.
 *
 * This is called after each recovered job settles. Because multiple jobs in
 * the same pipeline run may be recovering in parallel, we always recheck the
 * full sibling list — only the last one to finish will find every sibling
 * terminal and flip the run status.
 *
 * @param {string} pipelineRunId
 */
function maybeFinalisePipelineRun(pipelineRunId) {
  const TERMINAL = new Set(['COMPLETED', 'FAILED', 'CANCELLED', 'TIMEOUT']);

  const jobs = db.getJobsForRun(pipelineRunId);

  // If any sibling is still running, it's not our turn to close the run
  if (jobs.some(j => !TERMINAL.has(j.status))) return;

  const anyFailed = jobs.some(j => j.status !== 'COMPLETED');
  const finalStatus = anyFailed ? 'FAILED' : 'COMPLETED';

  db.updatePipelineRunStatus(pipelineRunId, finalStatus);
  console.log(`[recovery] Pipeline run ${pipelineRunId} finalised: ${finalStatus}`);
}
