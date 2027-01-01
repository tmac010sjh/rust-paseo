// In-process Node reference with the same startup receipt as the isolated Rust CLI.
import {join} from 'node:path';
import {once} from 'node:events';
import {startReference} from './reference.mjs';

const home = join(process.cwd(), '.paseo');
try {
  const daemon = await startReference(process.argv[2], home);
  try {
    const stop = once(process, 'SIGTERM');
    console.log(JSON.stringify({pid:process.pid, home, action:'started',
      listen:'127.0.0.1:' + daemon.port}));
    await stop;
  } finally {
    await daemon.close();
  }
} catch {
  process.exitCode = 2;
}
