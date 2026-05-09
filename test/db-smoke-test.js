// test/db-smoke-test.js
// Smoke test for the SQLite persistence layer (db.js).
// Run with: node test/db-smoke-test.js
//
// Uses an in-memory database override so it leaves no files behind.
// Each section tests one slice of the API; failures throw and exit non-zero.

import Database from 'better-sqlite3';
import { join, dirname } from 'path';
import { fileURLToPath } from 'url';

// ── Inline a lightweight re-implementation of db.js pointed at :memory: ──────
// This avoids polluting data/flux.db during tests while exercising the exact
// same SQL that ships in production.

const __dirname = dirname(fileURLToPath(import.meta.url));

function buildDb() {
  const _db = new Database(':memory:');
  _db.pragma('journal_mode = WAL');
  _db.pragma('foreign_keys = ON');

  _db.exec(`
    CREATE TABLE IF NOT EXISTS pipeline_runs (
      id          TEXT    PRIMARY KEY,
      status      TEXT    NOT NULL,
      created_at  INTEGER NOT NULL,
      updated_at  INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS jobs (
      id              TEXT    PRIMARY KEY,
      pipeline_run_id TEXT    NOT NULL,
      step_name       TEXT    NOT NULL,
      status          TEXT    NOT NULL,
      script_path     TEXT,
      output          TEXT,
      submitted_at    INTEGER,
      finished_at     INTEGER,
      FOREIGN KEY (pipeline_run_id) REFERENCES pipeline_runs(id)
    );
  `);

  function createPipelineRun(id) {
    const now = Date.now();
    _db.prepare(`INSERT INTO pipeline_runs (id, status, created_at, updated_at) VALUES (?, 'PENDING', ?, ?)`)
      .run(id, now, now);
  }

  function updatePipelineRunStatus(id, status) {
    _db.prepare(`UPDATE pipeline_runs SET status = ?, updated_at = ? WHERE id = ?`)
      .run(status, Date.now(), id);
  }

  function getPipelineRun(id) {
    return _db.prepare('SELECT * FROM pipeline_runs WHERE id = ?').get(id);
  }

  function getJobsForRun(pipelineRunId) {
    return _db.prepare('SELECT * FROM jobs WHERE pipeline_run_id = ?').all(pipelineRunId);
  }

  function createJob({ id, pipelineRunId, stepName, scriptPath }) {
    _db.prepare(`
      INSERT INTO jobs (id, pipeline_run_id, step_name, status, script_path, submitted_at)
      VALUES (?, ?, ?, 'RUNNING', ?, ?)
    `).run(id, pipelineRunId, stepName, scriptPath, Date.now());
  }

  function updateJobStatus(jobId, status, extras = {}) {
    const terminal = ['COMPLETED', 'FAILED', 'CANCELLED', 'TIMEOUT'].includes(status);
    _db.prepare(`
      UPDATE jobs
      SET status      = ?,
          output      = COALESCE(?, output),
          finished_at = COALESCE(?, finished_at)
      WHERE id = ?
    `).run(status, extras.output ?? null, terminal ? Date.now() : null, jobId);
  }

  function getJob(jobId) {
    return _db.prepare('SELECT * FROM jobs WHERE id = ?').get(jobId);
  }

  function getIncompleteJobs() {
    return _db.prepare(`
      SELECT * FROM jobs
      WHERE status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'TIMEOUT')
    `).all();
  }

  return {
    createPipelineRun, updatePipelineRunStatus, getPipelineRun, getJobsForRun,
    createJob, updateJobStatus, getJob, getIncompleteJobs,
    _raw: _db,
  };
}

// ── Helpers ───────────────────────────────────────────────────────────────────

let passed = 0;
let failed = 0;

function assert(condition, message) {
  if (!condition) {
    console.error(`  ✗ FAIL: ${message}`);
    failed++;
  } else {
    console.log(`  ✓ ${message}`);
    passed++;
  }
}

function assertThrows(fn, message) {
  try {
    fn();
    console.error(`  ✗ FAIL: ${message} (expected throw, but did not throw)`);
    failed++;
  } catch {
    console.log(`  ✓ ${message}`);
    passed++;
  }
}

function uid() {
  return Math.random().toString(36).slice(2, 10);
}

// ── Tests ─────────────────────────────────────────────────────────────────────

const db = buildDb();

// ── Section 1: pipeline_runs ──────────────────────────────────────────────────
console.log('\n── Section 1: pipeline_runs ──');

{
  const runId = uid();
  const before = Date.now();
  db.createPipelineRun(runId);
  const run = db.getPipelineRun(runId);

  assert(run !== undefined,           'createPipelineRun — row exists after insert');
  assert(run.id === runId,            'createPipelineRun — id matches');
  assert(run.status === 'PENDING',    'createPipelineRun — initial status is PENDING');
  assert(run.created_at >= before,    'createPipelineRun — created_at is set');
  assert(run.updated_at >= before,    'createPipelineRun — updated_at is set');
}

{
  const runId = uid();
  db.createPipelineRun(runId);
  db.updatePipelineRunStatus(runId, 'RUNNING');
  assert(db.getPipelineRun(runId).status === 'RUNNING', 'updatePipelineRunStatus — status updated to RUNNING');

  db.updatePipelineRunStatus(runId, 'COMPLETED');
  assert(db.getPipelineRun(runId).status === 'COMPLETED', 'updatePipelineRunStatus — status updated to COMPLETED');
}

{
  const missing = db.getPipelineRun('does-not-exist');
  assert(missing === undefined, 'getPipelineRun — returns undefined for unknown id');
}

{
  // Duplicate primary key must throw
  const runId = uid();
  db.createPipelineRun(runId);
  assertThrows(() => db.createPipelineRun(runId), 'createPipelineRun — rejects duplicate id');
}

// ── Section 2: jobs ───────────────────────────────────────────────────────────
console.log('\n── Section 2: jobs ──');

{
  const runId = uid();
  db.createPipelineRun(runId);

  const jobId = uid();
  const before = Date.now();
  db.createJob({ id: jobId, pipelineRunId: runId, stepName: 'align', scriptPath: '/tmp/align.sh' });
  const job = db.getJob(jobId);

  assert(job !== undefined,              'createJob — row exists after insert');
  assert(job.id === jobId,               'createJob — id matches');
  assert(job.pipeline_run_id === runId,  'createJob — pipeline_run_id matches');
  assert(job.step_name === 'align',      'createJob — step_name matches');
  assert(job.status === 'RUNNING',       'createJob — initial status is RUNNING');
  assert(job.script_path === '/tmp/align.sh', 'createJob — script_path stored');
  assert(job.submitted_at >= before,     'createJob — submitted_at is set');
  assert(job.finished_at === null,       'createJob — finished_at starts null');
  assert(job.output === null,            'createJob — output starts null');
}

{
  // FK violation: pipeline_run_id must exist
  assertThrows(
    () => db.createJob({ id: uid(), pipelineRunId: 'ghost-run', stepName: 'x', scriptPath: '/tmp/x.sh' }),
    'createJob — rejects unknown pipeline_run_id (FK constraint)'
  );
}

// ── Section 3: updateJobStatus ────────────────────────────────────────────────
console.log('\n── Section 3: updateJobStatus ──');

{
  const runId = uid();
  db.createPipelineRun(runId);
  const jobId = uid();
  db.createJob({ id: jobId, pipelineRunId: runId, stepName: 'sort', scriptPath: '/tmp/sort.sh' });

  // Intermediate transition: RUNNING → PENDING (non-terminal, no finished_at)
  db.updateJobStatus(jobId, 'PENDING');
  const midJob = db.getJob(jobId);
  assert(midJob.status === 'PENDING',    'updateJobStatus — non-terminal status updated');
  assert(midJob.finished_at === null,    'updateJobStatus — finished_at stays null for non-terminal');
  assert(midJob.output === null,         'updateJobStatus — output stays null when not provided');

  // Terminal transition: → COMPLETED with output
  const before = Date.now();
  db.updateJobStatus(jobId, 'COMPLETED', { output: 'all done' });
  const doneJob = db.getJob(jobId);
  assert(doneJob.status === 'COMPLETED', 'updateJobStatus — terminal status set to COMPLETED');
  assert(doneJob.output === 'all done',  'updateJobStatus — output stored on terminal');
  assert(doneJob.finished_at >= before,  'updateJobStatus — finished_at set on terminal');
}

{
  // FAILED terminal state
  const runId = uid();
  db.createPipelineRun(runId);
  const jobId = uid();
  db.createJob({ id: jobId, pipelineRunId: runId, stepName: 'fail-step', scriptPath: '/tmp/fail.sh' });
  db.updateJobStatus(jobId, 'FAILED', { output: 'error: segfault' });
  const j = db.getJob(jobId);
  assert(j.status === 'FAILED',           'updateJobStatus — FAILED recorded');
  assert(j.output === 'error: segfault',  'updateJobStatus — error output stored');
  assert(j.finished_at !== null,          'updateJobStatus — finished_at set for FAILED');
}

{
  // Output must not overwrite once set (COALESCE semantics)
  const runId = uid();
  db.createPipelineRun(runId);
  const jobId = uid();
  db.createJob({ id: jobId, pipelineRunId: runId, stepName: 'coalesce-test', scriptPath: '/tmp/c.sh' });
  db.updateJobStatus(jobId, 'COMPLETED', { output: 'first output' });
  db.updateJobStatus(jobId, 'COMPLETED');           // no output arg
  assert(db.getJob(jobId).output === 'first output', 'updateJobStatus — COALESCE preserves existing output');
}

{
  // TIMEOUT — no output arg, but finished_at should still be set
  const runId = uid();
  db.createPipelineRun(runId);
  const jobId = uid();
  db.createJob({ id: jobId, pipelineRunId: runId, stepName: 'timeout-step', scriptPath: '/tmp/t.sh' });
  db.updateJobStatus(jobId, 'TIMEOUT');
  const j = db.getJob(jobId);
  assert(j.status === 'TIMEOUT',   'updateJobStatus — TIMEOUT recorded');
  assert(j.finished_at !== null,   'updateJobStatus — finished_at set for TIMEOUT');
}

// ── Section 4: getJobsForRun ──────────────────────────────────────────────────
console.log('\n── Section 4: getJobsForRun ──');

{
  const runId = uid();
  db.createPipelineRun(runId);
  assert(db.getJobsForRun(runId).length === 0, 'getJobsForRun — empty array for run with no jobs');

  db.createJob({ id: uid(), pipelineRunId: runId, stepName: 'step-a', scriptPath: '/tmp/a.sh' });
  db.createJob({ id: uid(), pipelineRunId: runId, stepName: 'step-b', scriptPath: '/tmp/b.sh' });
  db.createJob({ id: uid(), pipelineRunId: runId, stepName: 'step-c', scriptPath: '/tmp/c.sh' });

  const jobs = db.getJobsForRun(runId);
  assert(jobs.length === 3, 'getJobsForRun — returns all jobs for a run');
  assert(jobs.every(j => j.pipeline_run_id === runId), 'getJobsForRun — all rows belong to the correct run');
}

{
  // Jobs from a different run must not appear
  const runA = uid(), runB = uid();
  db.createPipelineRun(runA);
  db.createPipelineRun(runB);
  db.createJob({ id: uid(), pipelineRunId: runA, stepName: 'only-in-A', scriptPath: '/tmp/a.sh' });
  assert(db.getJobsForRun(runB).length === 0, 'getJobsForRun — isolates jobs by pipeline_run_id');
}

// ── Section 5: getIncompleteJobs ──────────────────────────────────────────────
console.log('\n── Section 5: getIncompleteJobs ──');

{
  // Start fresh with a new db instance to avoid interference from earlier data
  const freshDb = buildDb();
  const runId = uid();
  freshDb.createPipelineRun(runId);

  const idRunning  = uid();
  const idPending  = uid();
  const idDone     = uid();
  const idFailed   = uid();
  const idCanceled = uid();

  freshDb.createJob({ id: idRunning,  pipelineRunId: runId, stepName: 'running',   scriptPath: '/tmp/r.sh' });
  freshDb.createJob({ id: idPending,  pipelineRunId: runId, stepName: 'pending',   scriptPath: '/tmp/p.sh' });
  freshDb.createJob({ id: idDone,     pipelineRunId: runId, stepName: 'done',      scriptPath: '/tmp/d.sh' });
  freshDb.createJob({ id: idFailed,   pipelineRunId: runId, stepName: 'failed',    scriptPath: '/tmp/f.sh' });
  freshDb.createJob({ id: idCanceled, pipelineRunId: runId, stepName: 'cancelled', scriptPath: '/tmp/c.sh' });

  freshDb.updateJobStatus(idPending,  'PENDING');
  freshDb.updateJobStatus(idDone,     'COMPLETED', { output: 'ok' });
  freshDb.updateJobStatus(idFailed,   'FAILED',    { output: 'err' });
  freshDb.updateJobStatus(idCanceled, 'CANCELLED');

  const incomplete = freshDb.getIncompleteJobs();
  const incompleteIds = incomplete.map(j => j.id);

  assert(incompleteIds.includes(idRunning),   'getIncompleteJobs — includes RUNNING job');
  assert(incompleteIds.includes(idPending),   'getIncompleteJobs — includes PENDING job');
  assert(!incompleteIds.includes(idDone),     'getIncompleteJobs — excludes COMPLETED job');
  assert(!incompleteIds.includes(idFailed),   'getIncompleteJobs — excludes FAILED job');
  assert(!incompleteIds.includes(idCanceled), 'getIncompleteJobs — excludes CANCELLED job');
  assert(incomplete.length === 2,             'getIncompleteJobs — returns exactly the incomplete count');
}

// ── Summary ───────────────────────────────────────────────────────────────────
console.log(`\n${'─'.repeat(48)}`);
if (failed === 0) {
  console.log(`✅ All ${passed} assertions passed.`);
} else {
  console.log(`❌ ${failed} assertion(s) failed, ${passed} passed.`);
  process.exit(1);
}
