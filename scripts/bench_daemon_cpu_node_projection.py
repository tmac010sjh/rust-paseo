#!/usr/bin/env python3
"""Inspect the offline v0.18.2 timeline after draining a short diagnostic run."""

import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import signal
import tempfile

from bench_high_concurrency import run_with_progress, save
from benchlib import real
from benchlib.model import BenchConfig
from benchlib.release import PEER, ReleaseTarget


# Only the private copy of the launcher observes the in-process store. Its
# terminal hook runs after the benchmark, before close() clears agent state.
CHECK = '''
const { writeFileSync } = await import('node:fs');
const manager = instance.daemon.agentManager;
const store = manager.timelineStore;
const { InMemoryAgentTimelineStore } = await import(pathToFileURL(
  join(serverRoot, 'dist/server/server/agent/agent-timeline-store.js')));
const counts = { in_memory: store instanceof InMemoryAgentTimelineStore,
  durable: manager.durableTimelineStore != null, registry: manager.registry != null, agents: {} };
for (const key of store.states.keys()) {
  const rows = store.getRows(key);
  const match = /^bench-stream:([0-9])$/.exec(rows[0]?.item?.text);
  assert.equal(rows[0]?.item?.type, 'user_message');
  assert.ok(match && !(match[1] in counts.agents));
  const agent = Number(match[1]);
  const ids = new Set();
  let valid = 0;
  for (const [i, row] of rows.slice(1).entries()) {
    if (row.item.type !== 'assistant_message') continue;
    if (row.item.messageId) ids.add(row.item.messageId);
    try {
      const d = JSON.parse(row.item.text);
      if (d.agent === agent && d.seq === i+1 && d.payload === 'x'.repeat(128) &&
          row.item.messageId === ['bench',agent,i+1].join('-')) valid++;
    } catch { /* A coalesced or invalid row does not match one business delta. */ }
  }
  counts.agents[agent] = { after_prompt: rows.length-1, ids: ids.size, valid };
}
writeFileSync(new URL('counts.json', import.meta.url), JSON.stringify(counts), { flag:'wx', mode:0o600 });
'''
SOURCES = ('bootstrap.js', 'persistence-hooks.js', 'test-utils/paseo-daemon.js',
           'agent/agent-manager.js', 'agent/agent-timeline-store.js',
           'agent/providers/pi/agent.js', 'agent/timeline-projection.js')


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def projection_evidence(data, tail):
    """Expose only numeric counts for the fixed source set, never message IDs."""
    keys = {str(i) for i in range(10)}
    agents, final = data['agents'], tail['final_source_emitted']
    if not isinstance(agents, dict) or not isinstance(final, dict) or not set(agents) <= keys:
        raise ValueError('invalid_sources')
    flags = {key: data[key] for key in ('in_memory', 'durable', 'registry')}
    if not all(type(flag) is bool for flag in flags.values()):
        raise ValueError('invalid_store_flags')
    rows = {}
    matches = (tail['provider_sources_stopped'] is True and set(agents) == set(final) == keys)
    for i in range(10):
        key = str(i)
        observed = agents.get(key, {})
        counts = {name: observed.get(name) for name in ('after_prompt', 'ids', 'valid')}
        counts['emitted'] = final.get(key)
        if any(n is not None and (type(n) is not int or n < 0) for n in counts.values()):
            raise ValueError('invalid_counts')
        rows[key] = counts
        if not counts['emitted'] or len(set(counts.values())) != 1:
            matches = False
    return {**flags, 'by_agent': rows, 'every_source_matches': matches}


async def diagnose(directory):
    original = real.NODE_WORKER
    code = original.read_text()
    marker = 'input.close();'
    if code.count(marker) != 1:
        raise ValueError('launcher_changed')
    server = real.UPSTREAM_ROOT / 'node_modules/@getpaseo/server'
    if json.loads((server / 'package.json').read_bytes())['version'] != '0.18.2':
        raise ValueError('unexpected_server_version')
    server = server / 'dist/server/server'
    fingerprints = {name: digest(server / name) for name in SOURCES}
    worker = directory / 'probe.mjs'
    worker.write_text(code.replace(marker, CHECK + marker))
    target = ReleaseTarget('node')
    target.verify_stream_tail = True
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    # This standalone process runs exactly one target. Use the existing launcher
    # checks for the temporary home, peer, credentials and loopback endpoint.
    real.NODE_WORKER = worker
    try:
        report = await run_with_progress(target, BenchConfig(duration=15), 'node', 0)
    finally:
        real.NODE_WORKER = original
        loop.remove_signal_handler(signal.SIGTERM)
    if not target.cleanup_completed or fingerprints != {name: digest(server / name) for name in SOURCES}:
        raise RuntimeError('unverified_diagnostic')
    rows = json.loads((directory / 'counts.json').read_bytes())
    stats = report['stream_diagnostics']['whole_run']
    return {
        'schema_version': 1, 'node': '0.18.2', 'eligible': False, 'node_sources': fingerprints,
        'original': digest(original), 'probe': digest(worker), 'peer': digest(PEER),
        'config': report['config'], 'checks': report['acceptance']['checks'],
        'cleanup_completed': target.cleanup_completed, 'self_test_passed': report['self_test_passed'],
        'requests': {k: {s: r[s] for s in ('offered', 'succeeded', 'timeouts', 'errors', 'overload')}
                     for k, r in report['requests'].items() if '.' not in k},
        'stream_errors': {key: stats[key] for key in ('errors', 'gaps', 'duplicates', 'out_of_order', 'invalid')},
        'projection': projection_evidence(rows, report['stream_tail']),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    output = parser.parse_args().output
    try:
        if output.exists():
            raise ValueError('new_output_required')
        with tempfile.TemporaryDirectory(dir=output.parent, prefix='node-check-') as tmp:
            doc = asyncio.run(diagnose(Path(tmp).resolve()))
        save(output, doc)
    except (RuntimeError, OSError, ValueError, TypeError, KeyError, EOFError, asyncio.CancelledError):
        print(json.dumps({'error': 'projection_diagnostic_failed'}))
        return 2
    matched = doc['projection']['every_source_matches']
    print(json.dumps({'projection_matches': matched, 'self_test_passed': doc['self_test_passed'],
                      'eligible': False}))
    return 0 if matched and doc['self_test_passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
