// test/api-smoke-test.js
// End-to-end smoke test for the Flux HPC REST API.
// Spins up the real Express server against WSL2 (fake-sbatch/squeue),
// exercises every endpoint, then shuts down cleanly.
//
// Run with: node test/api-smoke-test.js
//
// Prerequisites (same as smoke-test.js):
//   1. WSL2 running with OpenSSH server active
//   2. fake-sbatch and fake-squeue installed in ~/bin/ on WSL2
//   3. ~/bin on the remote PATH
//   4. Update SSH_CONFIG below to match your setup

import { readFileSync } from 'fs';
import { connect } from '../src/ssh.js';
import { createApp } from '../src/api.js';

const SSH_CONFIG = {
  host:       '172.31.40.182',
  port:       22,
  username:   'hello',
  privateKey: readFileSync('//wsl$/Ubuntu/home/hello/.ssh/FluxHPC_key'),
};

const RUNNER_OPTS = {
  sbatch:         'bash ~/bin/fake-sbatch',
  squeue:         'bash ~/bin/fake-squeue',
  pollIntervalMs: 800,
};

const PORT = 3001;   // avoid colliding with a running dev server on 3000
const BASE = `http://localhost:${PORT}`;

// ── Helpers ───────────────────────────────────────────────────────────────────

function sleep(ms) {
  return new Promise(res => setTimeout(res, ms));
}

async function api(method, path, body) {
  const res = await fetch(`${BASE}${path}`, {
    method,
    headers: { 'Content-Type': 'application/json' },
    body: body != null ? JSON.stringify(body) : undefined,
  });
  const json = await res.json();
  return { status: res.status, body: json };
}

/** Poll GET /pipelines/:id until its status is terminal or we time out. */
async function pollPipeline(id, { timeoutMs = 30_000, intervalMs = 600 } = {}) {
  const TERMINAL = new Set(['COMPLETED', 'FAILED', 'CANCELLED', 'TIMEOUT']);
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const { body } = await api('GET', `/pipelines/${id}`);
    if (TERMINAL.has(body.status)) return body;
    await sleep(intervalMs);
  }
  throw new Error(`Pipeline ${id} did not reach a terminal state within ${timeoutMs}ms`);
}

let passed = 0, failed = 0;

function assert(cond, msg) {
  if (cond) { console.log(`  ✓ ${msg}`); passed++; }
  else       { console.error(`  ✗ FAIL: ${msg}`); failed++; }
}

// ── Test runner ───────────────────────────────────────────────────────────────

async function runTests() {
  // ── Test 1: 400 on bad request bodies ─────────────────────────────────────
  console.log('\n── Test 1: POST /pipelines — validation errors ──');

  {
    const r = await api('POST', '/pipelines', {});
    assert(r.status === 400, 'missing name → 400');
    assert(typeof r.body.error === 'string', 'error message present');
  }
  {
    const r = await api('POST', '/pipelines', { name: 'x' });
    assert(r.status === 400, 'missing steps → 400');
  }
  {
    const r = await api('POST', '/pipelines', { name: 'x', steps: [] });
    assert(r.status === 400, 'empty steps → 400');
  }
  {
    const r = await api('POST', '/pipelines', {
      name: 'x',
      steps: [{ name: 'a', script: '#!/bin/bash\necho hi', dependsOn: ['ghost'] }],
    });
    assert(r.status === 400, 'unknown dependsOn → 400');
    assert(r.body.error.includes('ghost'), 'error names the bad dependency');
  }

  // ── Test 2: 404 on unknown IDs ─────────────────────────────────────────────
  console.log('\n── Test 2: 404 on unknown IDs ──');

  {
    const r = await api('GET', '/pipelines/does-not-exist');
    assert(r.status === 404, 'GET /pipelines/:id unknown → 404');
  }
  {
    const r = await api('GET', '/jobs/99999');
    assert(r.status === 404, 'GET /jobs/:jobId unknown → 404');
  }

  // ── Test 3: Single successful step ────────────────────────────────────────
  console.log('\n── Test 3: POST /pipelines — single step, succeeds ──');

  {
    const r = await api('POST', '/pipelines', {
      name: 'smoke-single',
      steps: [{
        name:   'hello',
        script: '#!/bin/bash\n#SBATCH --ntasks=1\necho "Hello from API smoke test"\nsleep 1\n',
      }],
    });

    assert(r.status === 202,                        '202 Accepted on submit');
    assert(typeof r.body.pipelineRunId === 'string','pipelineRunId returned');
    assert(r.body.status === 'RUNNING',             'initial status is RUNNING');
    assert(r.body.steps.length === 1,               'one step echoed back');
    assert(r.body.steps[0].name === 'hello',        'step name matches');

    const pipelineRunId = r.body.pipelineRunId;
    console.log(`  pipeline: ${pipelineRunId}`);

    const run = await pollPipeline(pipelineRunId);

    assert(run.status === 'COMPLETED',              'pipeline run → COMPLETED');
    assert(Array.isArray(run.jobs),                 'jobs array present');
    assert(run.jobs.length === 1,                   'one job recorded');

    const job = run.jobs[0];
    assert(job.stepName === 'hello',                'stepName matches');
    assert(job.status === 'COMPLETED',              'job status COMPLETED');
    assert(job.output.includes('Hello from API'),   'stdout captured in output');
    assert(typeof job.jobId === 'string',           'jobId is a string');
    assert(job.submittedAt > 0,                     'submittedAt set');
    assert(job.finishedAt > job.submittedAt,        'finishedAt after submittedAt');

    // ── Also verify GET /jobs/:jobId ────────────────────────────────────────
    console.log('\n  (also checking GET /jobs/:jobId)');
    const jr = await api('GET', `/jobs/${job.jobId}`);
    assert(jr.status === 200,                        'GET /jobs/:jobId → 200');
    assert(jr.body.jobId === job.jobId,              'jobId matches');
    assert(jr.body.pipelineRunId === pipelineRunId,  'pipelineRunId matches');
    assert(jr.body.output.includes('Hello from API'),'output present on job endpoint');
  }

  // ── Test 4: Single failing step ───────────────────────────────────────────
  console.log('\n── Test 4: POST /pipelines — single step, fails ──');

  {
    const r = await api('POST', '/pipelines', {
      name: 'smoke-fail',
      steps: [{
        name:   'will-fail',
        script: '#!/bin/bash\necho "About to fail"\nexit 1\n',
      }],
    });

    assert(r.status === 202, '202 on submit even for a script that will fail');
    const run = await pollPipeline(r.body.pipelineRunId);

    assert(run.status === 'FAILED',             'pipeline run → FAILED');
    assert(run.jobs[0].status === 'FAILED',     'job status → FAILED');
    assert(run.jobs[0].output.includes('About to fail'), 'output captured on failure');
  }

  // ── Test 5: Multi-step pipeline with dependency ───────────────────────────
  console.log('\n── Test 5: POST /pipelines — two steps, sequential ──');

  {
    const r = await api('POST', '/pipelines', {
      name: 'smoke-chain',
      steps: [
        {
          name:   'step-one',
          script: '#!/bin/bash\necho "Step 1 done"\n',
        },
        {
          name:      'step-two',
          script:    '#!/bin/bash\necho "Step 2 done"\n',
          dependsOn: ['step-one'],
        },
      ],
    });

    assert(r.status === 202,        '202 on submit');
    assert(r.body.steps.length === 2, 'both steps echoed back');

    const run = await pollPipeline(r.body.pipelineRunId, { timeoutMs: 45_000 });

    assert(run.status === 'COMPLETED', 'pipeline run → COMPLETED');
    assert(run.jobs.length === 2,      'two jobs recorded');

    const byName = Object.fromEntries(run.jobs.map(j => [j.stepName, j]));
    assert(byName['step-one'].status === 'COMPLETED',   'step-one COMPLETED');
    assert(byName['step-two'].status === 'COMPLETED',   'step-two COMPLETED');
    assert(byName['step-one'].finishedAt <= byName['step-two'].submittedAt + 2000,
      'step-two submitted after step-one finished (ordering preserved)');
    assert(byName['step-two'].output.includes('Step 2 done'), 'step-two output captured');
  }

  // ── Test 6: GET /pipelines/:id shape ─────────────────────────────────────
  console.log('\n── Test 6: GET /pipelines/:id — response shape ──');

  {
    const post = await api('POST', '/pipelines', {
      name: 'smoke-shape',
      steps: [{ name: 'shape-check', script: '#!/bin/bash\necho ok\n' }],
    });
    const id = post.body.pipelineRunId;
    const run = await pollPipeline(id);

    assert(typeof run.id === 'string',        'id present');
    assert(typeof run.status === 'string',    'status present');
    assert(typeof run.createdAt === 'number', 'createdAt is a number (ms)');
    assert(typeof run.updatedAt === 'number', 'updatedAt is a number (ms)');
    assert(run.updatedAt >= run.createdAt,    'updatedAt >= createdAt');
    assert(Array.isArray(run.jobs),           'jobs is an array');

    const job = run.jobs[0];
    assert('jobId'         in job, 'job has jobId');
    assert('pipelineRunId' in job, 'job has pipelineRunId');
    assert('stepName'      in job, 'job has stepName');
    assert('status'        in job, 'job has status');
    assert('scriptPath'    in job, 'job has scriptPath');
    assert('submittedAt'   in job, 'job has submittedAt');
    assert('finishedAt'    in job, 'job has finishedAt');
    assert('output'        in job, 'job has output');
  }
}

// ── Main ──────────────────────────────────────────────────────────────────────

async function main() {
  console.log('🔌 Connecting to WSL2...');
  const ssh = await connect(SSH_CONFIG);
  console.log('✅ Connected.\n');

  const app = createApp(ssh, RUNNER_OPTS);
  const server = app.listen(PORT, () =>
    console.log(`🚀 Test server listening on :${PORT}\n`)
  );

  try {
    await runTests();
  } finally {
    server.close();
    ssh.close();
  }

  console.log(`\n${'─'.repeat(48)}`);
  if (failed === 0) {
    console.log(`✅ All ${passed} assertions passed.`);
  } else {
    console.log(`❌ ${failed} assertion(s) failed, ${passed} passed.`);
    process.exit(1);
  }
}

main().catch(err => {
  console.error('\n❌ API smoke test crashed:', err.message);
  process.exit(1);
});
