import { Client } from 'ssh2';
import { readFileSync } from 'fs';

const conn = new Client();

conn.on('ready', () => {
  console.log('SSH connection established');

  conn.exec('echo "Hello from WSL2" && whoami && pwd', (err, stream) => {
    if (err) throw err;

    stream.on('data', (data) => {
      console.log('STDOUT:', data.toString());
    });

    stream.stderr.on('data', (data) => {
      console.error('STDERR:', data.toString());
    });

    stream.on('close', (code) => {
      console.log('Exit code:', code);
      conn.end();
    });
  });

}).connect({
  host: '172.31.40.182',       // ← your WSL2 IP from Step 3
  port: 22,
  username: 'hello', // ← your WSL2 username
  privateKey: readFileSync('//wsl$/Ubuntu/home/hello/.ssh/FluxHPC_key')
});