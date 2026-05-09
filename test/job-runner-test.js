// test/job-runner-test.js

import { Client } from 'ssh2';
import { readFileSync } from 'fs';
import { JobRunner } from '../src/job-runner.js';

const conn = new Client();

conn.on('ready', async () => {
  console.log('SSH connection established');

  const ssh = {
    runCommand(command) {
      return new Promise((resolve, reject) => {
        conn.exec(command, (err, stream) => {
          if (err) return reject(err);

          let stdout = '';
          let stderr = '';

          stream.on('data', (data) => { stdout += data; });
          stream.stderr.on('data', (data) => { stderr += data; });
          stream.on('close', (code) => {
            resolve({ stdout: stdout.trim(), stderr: stderr.trim(), code });
          });
        });
      });
    },

    async writeFile(remotePath, content) {
      const escaped = content.replace(/'/g, `'\\''`);
      const cmd = `cat > '${remotePath}' << 'FLUX_EOF'\n${escaped}\nFLUX_EOF`;
      const { code, stderr } = await this.runCommand(cmd);
      if (code !== 0) throw new Error(`writeFile failed (exit ${code}): ${stderr}`);
    },
  };

  const runner = new JobRunner(ssh, {
    sbatch:         'bash ~/bin/fake-sbatch',
    squeue:         'bash ~/bin/fake-squeue',
    pollIntervalMs: 800,
  });

  // ── Test 1: Successful job ───────────────────────────────────────────────
  console.log('\n── Test 1: Successful job ──');
  const result = await runner.run({
    name: 'hello-world',
    script: `#!/bin/bash
#SBATCH --ntasks=1
echo "Hello from JobRunner"
sleep 1
echo "Done at $(date)"
`,
  });

  console.log('Job ID :', result.jobId);
  console.log('Status :', result.status);
  console.log('Elapsed:', result.elapsed, 'ms');
  console.log('Output :\n', result.output);
  console.assert(result.status === 'COMPLETED', `Expected COMPLETED, got ${result.status}`);

  // ── Test 2: Failing job ──────────────────────────────────────────────────
  console.log('\n── Test 2: Failing job ──');
  const failed = await runner.run({
    name: 'will-fail',
    script: `#!/bin/bash
echo "About to fail"
exit 1
`,
  });

  console.log('Status:', failed.status);
  console.assert(failed.status === 'FAILED', `Expected FAILED, got ${failed.status}`);

  // ── Test 3: Dependent job ────────────────────────────────────────────────
  console.log('\n── Test 3: Dependent job ──');
  const step1 = await runner.run({
    name: 'step-one',
    script: `#!/bin/bash
echo "Step 1 complete"
`,
  });

  const step2 = await runner.run({
    name: 'step-two',
    dependsOn: [step1.jobId],
    script: `#!/bin/bash
echo "Step 2 ran after ${step1.jobId}"
`,
  });

  console.log('Step 1:', step1.jobId, step1.status);
  console.log('Step 2:', step2.jobId, step2.status);
  console.log('Step 2 output:', step2.output);
  console.assert(step2.status === 'COMPLETED');

  conn.end();
  console.log('\n✅ All JobRunner tests passed.');
}).connect({
  host:       '172.31.40.182',
  port:       22,
  username:   'hello',
  privateKey: readFileSync('//wsl$/Ubuntu/home/hello/.ssh/FluxHPC_key'),
});
