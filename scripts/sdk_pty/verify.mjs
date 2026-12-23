#!/usr/bin/env node
import { fileURLToPath } from 'node:url';

// Keep the verifier PID for signals. Linux subreaping must be enabled before
// starting the daemon: each real PTY can be in its own process group/session.
const python = '/usr/bin/python3';
const watchdog = fileURLToPath(new URL('run.py', import.meta.url));
process.execve(python, [python, '-IB', watchdog, process.execPath, ...process.argv.slice(2)], {
  PATH: '/usr/bin:/bin', LANG: 'C.UTF-8',
});
