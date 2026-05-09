// src/api.js
// Flux HPC — Express REST API
//
// Endpoints:
//   POST /pipelines          — define and submit a pipeline
//   GET  /pipelines/:id      — poll overall pipeline status + all steps
//   GET  /jobs/:jobId        — get a single step's status and output
//
// POST /pipelines returns immediately (202) and runs submission in the
// background. Callers poll GET /pipelines/:id until status is terminal.
//
// Usage:
//   import { createApp } from './api.js';
//   const app = createApp(ssh, { sbatch: 'fake-sbatch', squeue: 'fake-squeue' });
//   app.listen(3000);

import express from 'express';
import { randomUUID } from 'crypto';
import { JobRunner } from './job-runner.js';
import { db } from './db.js';

export function createApp(ssh, runnerOpts = {}) {
  const app = express();
  app.use(express.json());

  const runner = new JobRunner(ssh, runnerOpts);

  // ── POST /pipelines ───────────────────────────────────────────────────────
  //
  // Body:
  // {
  //   "name": "my-pipeline",
  //   "steps": [
  //     { "name": "trim",  "script": "#!/bin/bash\n…", "dependsOn": [] },
  //     { "name": "align", "script": "#!/bin/bash\n…", "dependsOn": ["trim"] }
  //   ]
  // }
  //
  // 202: { pipelineRunId, status: "RUNNING", steps: [{name, status: "PENDING"}] }
  // 400: { error: "…" }

  app.post('/pipelines', (req, res) => {
    const { name, steps } = req.body ?? {};

    if (!name || typeof name !== 'string')
      return res.status(400).json({ error: '"name" is required and must be a string.' });
    if (!Array.isArray(steps) || steps.length === 0)
      return res.status(400).json({ error: '"steps" must be a non-empty array.' });

    const stepNames = new Set(steps.map(s => s.name));

    for (const step of steps) {
      if (!step.name || typeof step.name !== 'string')
        return res.status(400).json({ error: 'Each step must have a "name" string.' });
      if (!step.script || typeof step.script !== 'string')
        return res.status(400).json({ error: `Step "${step.name}" must have a "script" string.` });
      for (const dep of (step.dependsOn ?? []))
        if (!stepNames.has(dep))
          return res.status(400).json({ error: `Step "${step.name}" lists unknown dependency "${dep}".` });
    }

    const pipelineRunId = randomUUID();
    db.createPipelineRun(pipelineRunId);
    db.updatePipelineRunStatus(pipelineRunId, 'RUNNING');

    // Fire-and-forget — respond before jobs finish
    submitPipeline(runner, pipelineRunId, steps).catch((err) => {
      console.error(`[pipeline ${pipelineRunId}] unhandled error:`, err.message);
      db.updatePipelineRunStatus(pipelineRunId, 'FAILED');
    });

    return res.status(202).json({
      pipelineRunId,
      status: 'RUNNING',
      steps: steps.map(s => ({ name: s.name, status: 'PENDING' })),
    });
  });

  // ── GET /pipelines/:id ────────────────────────────────────────────────────
  //
  // 200: { id, status, createdAt, updatedAt, jobs: [ formatJob(row), … ] }
  // 404: { error }

  app.get('/pipelines/:id', (req, res) => {
    const run = db.getPipelineRun(req.params.id);
    if (!run)
      return res.status(404).json({ error: `Pipeline run "${req.params.id}" not found.` });

    return res.json({
      id:        run.id,
      status:    run.status,
      createdAt: run.created_at,
      updatedAt: run.updated_at,
      jobs:      db.getJobsForRun(run.id).map(formatJob),
    });
  });

  // ── GET /jobs/:jobId ──────────────────────────────────────────────────────
  //
  // 200: formatJob(row)    404: { error }

  app.get('/jobs/:jobId', (req, res) => {
    const job = db.getJob(req.params.jobId);
    if (!job)
      return res.status(404).json({ error: `Job "${req.params.jobId}" not found.` });
    return res.json(formatJob(job));
  });

  return app;
}

// ── Internal helpers ──────────────────────────────────────────────────────────

/**
 * Submit all steps in dependency order, threading real SLURM job IDs through
 * to downstream steps.
 *
 * Steps with no dependsOn start immediately (and in parallel if multiple roots
 * exist). Steps with dependsOn wait for all named upstreams to resolve locally
 * before being submitted — this lets us pass real SLURM IDs to --dependency
 * and also short-circuit the graph if an upstream fails.
 */
async function submitPipeline(runner, pipelineRunId, steps) {
  const resultByName = new Map();  // name → Promise<JobResult>

  for (const step of steps) {
    const deps = step.dependsOn ?? [];

    const promise = Promise.all(deps.map(d => resultByName.get(d)))
      .then(async (upstreams) => {
        for (const up of upstreams) {
          if (up.status !== 'COMPLETED')
            throw new Error(
              `Upstream job ${up.jobId} ended with "${up.status}" — skipping "${step.name}".`
            );
        }
        return runner.run({
          name:          step.name,
          script:        step.script,
          dependsOn:     upstreams.map(u => u.jobId),
          pipelineRunId,
        });
      });

    resultByName.set(step.name, promise);
  }

  const settled = await Promise.allSettled(resultByName.values());
  const failed  = settled.some(r => r.status === 'rejected' || r.value?.status !== 'COMPLETED');
  db.updatePipelineRunStatus(pipelineRunId, failed ? 'FAILED' : 'COMPLETED');
}

function formatJob(row) {
  return {
    jobId:         row.id,
    pipelineRunId: row.pipeline_run_id,
    stepName:      row.step_name,
    status:        row.status,
    scriptPath:    row.script_path,
    submittedAt:   row.submitted_at,
    finishedAt:    row.finished_at,
    output:        row.output,
  };
}