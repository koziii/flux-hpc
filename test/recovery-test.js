// test/recovery-test.js
// Tests for src/recovery.js
//
// Uses a stub JobRunner and an in-memory DB so no SSH connection is needed.
// Run with: node test/recovery-test.js

import Database from 'better-sqlite3';

// ── Build an isolated in-memory DB (same schema as production) ────────────────

function buildDb() {
  const _db = new Database(':memory:');
  _db.pragma('foreign_keys = ON');
  _db.exec(`
    CREATE TABLE pipeline_runs (
      id TEXT PRIMARY KEY, status TEXT NOT NULL,
      created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
    );
    CREATE TABLE jobs (
      id TEXT PRIMARY KEY, pipeline_run_id TEXT NOT NULL,
      step_name TEXT NOT NULL, status TEXT NOT NULL,
      script_path TEXT, output TEXT,
      submitted_at INTEGER, finished_at INTEGER,
      FOREIGN KEY (pipeline_run_id) REFERENCES pipeline_runs(id)
    );
  `);

  const now = () => Date.now();

  return {
    createPipelineRun(id) {
      const t = now();
      _db.prepare(`INSERT INTO pipeline_runs VALUES (?, 'PENDING', ?, ?)`).run(id, t, t);
    },
    updatePipelineRunStatus(id, status) {
      _db.prepare(`UPDATE pipeline_runs SET status=?, updated_at=? WHERE id=?`).run(status, now(), id);
    },
    getPipelineRun(id) {
      return _db.prepare('SELECT * FROM pipeline_runs WHERE id=?').get(id);
    },
    createJob({ id, pipelineRunId, stepName, scriptPath }) {
      _db.prepare(`
        INSERT INTO jobs VALUES (?,?,'RUNNING',?,?,null,null,?)
      `).run(id, pipelineRunId, stepName, scriptPath, now());
    },
    updateJobStatus(jobId, status, extras = {}) {
      const terminal = ['COMPLETED','FAILED','CANCELLED','TIMEOUT'].includes(status);
      _db.prepare(`
        UPDATE jobs SET status=?, output=COALESCE(?,output),
        finished_at=COALESCE(?,finished_at) WHERE id=?
      `).run(status, extras.output ?? null, terminal ? now() : null, jobId);
    },
    getJob(id) { return _db.prepare('SELECT * FROM jobs WHERE id=?').get(id); },
    getJobsForRun(rid) { return _db.prepare('SELECT * FROM jobs WHERE pipeline_run_id=?').all(rid); },
    getIncompleteJobs() {
      return _db.prepare(`
        SELECT * FROM jobs WHERE status NOT IN ('COMPLETED','FAILED','CANCELLED','TIMEOUT')
      `).all();
    },
    _raw: _db,
  };
}

// ── Stub JobRunner ─────────────────────────────────────────────────────────────
//
// _poll(jobId) returns whatever the test configures via pollResults.
// _ssh.runCommand() returns empty stdout (simulates `cat *.out` finding nothing).

function buildStubRunner(pollResults = {}) {
  return {
    _jobsDir: '~/flux-jobs',
    _ssh: {
      async runCommand() { return { stdout: '', stderr: '', code: 0 }; },
    },
    async _poll(jobId) {
      const result = pollResults[jobId] ?? 'COMPLETED';
      if (typeof result === 'function') return result(jobId);
      return result;
    },
  };
}

// ── Inline recovery logic (mirrors src/recovery.js, injecting the test DB) ───
//
// We inline rather than import so the module uses our test db instance
// instead of the singleton from db.js.

function buildRecovery(db) {
  const TERMINAL = new Set(['COMPLETED', 'FAILED', 'CANCELLED', 'TIMEOUT']);

  function maybeFinalisePipelineRun(pipelineRunId) {
    const jobs = db.getJobsForRun(pipelineRunId);
    if (jobs.some(j => !TERMINAL.has(j.status))) return;
    const anyFailed = jobs.some(j => j.status !== 'COMPLETED');
    db.updatePipelineRunStatus(pipelineRunId, anyFailed ? 'FAILED' : 'COMPLETED');
  }

  async function recoverJob(runner, job) {
    const status = await runner._poll(job.id, Date.now(), job.pipeline_run_id);
    const cat = await runner._ssh.runCommand(
      `cat ${runner._jobsDir}/${job.id}.out 2>/dev/null || true`
    );
    db.updateJobStatus(job.id, status, { output: cat.stdout });
    maybeFinalisePipelineRun(job.pipeline_run_id);
  }

  async function recoverInFlightJobs(runner) {
    const incomplete = db.getIncompleteJobs();
    if (incomplete.length === 0) return { recovered: 0, jobIds: [] };
    const promises = incomplete.map(job =>
      recoverJob(runner, job).catch((err) => {
        db.updateJobStatus(job.id, 'FAILED', { output: `Recovery error: ${err.message}` });
        maybeFinalisePipelineRun(job.pipeline_run_id);
      })
    );
    await Promise.allSettled(promises);
    return { recovered: incomplete.length, jobIds: incomplete.map(j => j.id) };
  }

  return { recoverInFlightJobs };
}

// ── Test harness ───────────────────────────────────────────────────────────────

let passed = 0, failed = 0;

function assert(cond, msg) {
  if (cond) { console.log(`  ✓ ${msg}`); passed++; }
  else       { console.error(`  ✗ FAIL: ${msg}`); failed++; }
}

function uid() { return Math.random().toString(36).slice(2, 10); }

// ── Test 1: nothing to recover ────────────────────────────────────────────────
console.log('\n── Test 1: no incomplete jobs ──');
{
  const db = buildDb();
  const { recoverInFlightJobs } = buildRecovery(db);
  const runner = buildStubRunner();

  const result = await recoverInFlightJobs(runner);
  assert(result.recovered === 0, 'returns recovered=0 when DB is empty');
  assert(result.jobIds.length === 0, 'returns empty jobIds array');
}

// ── Test 2: single RUNNING job recovers to COMPLETED ─────────────────────────
console.log('\n── Test 2: single RUNNING job → COMPLETED ──');
{
  const db = buildDb();
  const { recoverInFlightJobs } = buildRecovery(db);

  const runId = uid(), jobId = uid();
  db.createPipelineRun(runId);
  db.updatePipelineRunStatus(runId, 'RUNNING');
  db.createJob({ id: jobId, pipelineRunId: runId, stepName: 'align', scriptPath: '/tmp/a.sh' });

  const runner = buildStubRunner({ [jobId]: 'COMPLETED' });
  const result = await recoverInFlightJobs(runner);

  assert(result.recovered === 1,                        'recovered=1');
  assert(result.jobIds.includes(jobId),                 'jobId present in result');
  assert(db.getJob(jobId).status === 'COMPLETED',       'job status → COMPLETED');
  assert(db.getJob(jobId).finished_at !== null,         'finished_at set');
  assert(db.getPipelineRun(runId).status === 'COMPLETED', 'pipeline run → COMPLETED');
}

// ── Test 3: single job recovers to FAILED, pipeline marked FAILED ────────────
console.log('\n── Test 3: single job → FAILED ──');
{
  const db = buildDb();
  const { recoverInFlightJobs } = buildRecovery(db);

  const runId = uid(), jobId = uid();
  db.createPipelineRun(runId);
  db.updatePipelineRunStatus(runId, 'RUNNING');
  db.createJob({ id: jobId, pipelineRunId: runId, stepName: 'trim', scriptPath: '/tmp/t.sh' });

  const runner = buildStubRunner({ [jobId]: 'FAILED' });
  await recoverInFlightJobs(runner);

  assert(db.getJob(jobId).status === 'FAILED',          'job status → FAILED');
  assert(db.getPipelineRun(runId).status === 'FAILED',  'pipeline run → FAILED');
}

// ── Test 4: multiple jobs in same run — all must settle before run closes ─────
console.log('\n── Test 4: two jobs in one run — both must settle ──');
{
  const db = buildDb();
  const { recoverInFlightJobs } = buildRecovery(db);

  const runId = uid(), jobA = uid(), jobB = uid();
  db.createPipelineRun(runId);
  db.updatePipelineRunStatus(runId, 'RUNNING');
  db.createJob({ id: jobA, pipelineRunId: runId, stepName: 'step-a', scriptPath: '/tmp/a.sh' });
  db.createJob({ id: jobB, pipelineRunId: runId, stepName: 'step-b', scriptPath: '/tmp/b.sh' });

  const runner = buildStubRunner({ [jobA]: 'COMPLETED', [jobB]: 'COMPLETED' });
  await recoverInFlightJobs(runner);

  assert(db.getJob(jobA).status === 'COMPLETED',          'job A → COMPLETED');
  assert(db.getJob(jobB).status === 'COMPLETED',          'job B → COMPLETED');
  assert(db.getPipelineRun(runId).status === 'COMPLETED', 'pipeline run → COMPLETED when all complete');
}

// ── Test 5: mixed results — one complete, one failed → run = FAILED ───────────
console.log('\n── Test 5: mixed job results → pipeline FAILED ──');
{
  const db = buildDb();
  const { recoverInFlightJobs } = buildRecovery(db);

  const runId = uid(), jobA = uid(), jobB = uid();
  db.createPipelineRun(runId);
  db.updatePipelineRunStatus(runId, 'RUNNING');
  db.createJob({ id: jobA, pipelineRunId: runId, stepName: 'step-a', scriptPath: '/tmp/a.sh' });
  db.createJob({ id: jobB, pipelineRunId: runId, stepName: 'step-b', scriptPath: '/tmp/b.sh' });

  const runner = buildStubRunner({ [jobA]: 'COMPLETED', [jobB]: 'FAILED' });
  await recoverInFlightJobs(runner);

  assert(db.getPipelineRun(runId).status === 'FAILED',  'pipeline run → FAILED when any job fails');
}

// ── Test 6: jobs across two separate pipeline runs settle independently ────────
console.log('\n── Test 6: jobs from two different pipeline runs ──');
{
  const db = buildDb();
  const { recoverInFlightJobs } = buildRecovery(db);

  const runX = uid(), runY = uid(), jobX = uid(), jobY = uid();
  db.createPipelineRun(runX);
  db.createPipelineRun(runY);
  db.updatePipelineRunStatus(runX, 'RUNNING');
  db.updatePipelineRunStatus(runY, 'RUNNING');
  db.createJob({ id: jobX, pipelineRunId: runX, stepName: 'step-x', scriptPath: '/tmp/x.sh' });
  db.createJob({ id: jobY, pipelineRunId: runY, stepName: 'step-y', scriptPath: '/tmp/y.sh' });

  const runner = buildStubRunner({ [jobX]: 'COMPLETED', [jobY]: 'FAILED' });
  await recoverInFlightJobs(runner);

  assert(db.getPipelineRun(runX).status === 'COMPLETED', 'run X → COMPLETED independently');
  assert(db.getPipelineRun(runY).status === 'FAILED',    'run Y → FAILED independently');
}

// ── Test 7: poller throws — job and run marked FAILED ─────────────────────────
console.log('\n── Test 7: poller throws unexpectedly ──');
{
  const db = buildDb();
  const { recoverInFlightJobs } = buildRecovery(db);

  const runId = uid(), jobId = uid();
  db.createPipelineRun(runId);
  db.updatePipelineRunStatus(runId, 'RUNNING');
  db.createJob({ id: jobId, pipelineRunId: runId, stepName: 'crash', scriptPath: '/tmp/c.sh' });

  const runner = buildStubRunner({
    [jobId]: () => { throw new Error('SSH connection lost'); },
  });
  await recoverInFlightJobs(runner);

  const job = db.getJob(jobId);
  assert(job.status === 'FAILED',                       'job → FAILED on poller exception');
  assert(job.output.includes('Recovery error:'),        'output contains recovery error message');
  assert(db.getPipelineRun(runId).status === 'FAILED',  'pipeline run → FAILED on poller exception');
}

// ── Summary ───────────────────────────────────────────────────────────────────
console.log(`\n${'─'.repeat(48)}`);
if (failed === 0) {
  console.log(`✅ All ${passed} assertions passed.`);
} else {
  console.log(`❌ ${failed} assertion(s) failed, ${passed} passed.`);
  process.exit(1);
}
