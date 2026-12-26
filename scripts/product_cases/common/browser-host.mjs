// No browser or provider is launched. Only the real Node daemon's test harness
// exposes the broker. Its pending operations are kept out of dual evidence.
import {isDeepStrictEqual as equal} from 'node:util';
import {setTimeout as delay} from 'node:timers/promises';

const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

function requireValue(value) {
  if (!value) throw Error('invalid host transition');
}

async function bounded(promise) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(Error('host step expired')), 4500);
    })]);
  } finally { clearTimeout(timer); }
}

export function browserHost() {
  const used = new Set();
  return async (client, c, trace, wire, registered, hash, broker) => {
    const {mode, registration} = c.host;
    const reference = c.reference_only === true;
    requireValue(reference === (mode !== 'registration') && (!reference || broker));
    const snapshots = [], updates = [], settled = [], pending = [], jobs = [];
    let stage = 'open', errors = 0, handle;
    const ids = new Map();
    function bind(id, label) {
      requireValue(typeof id === 'string' && uuid.test(id) && !used.has(id));
      ids.set(id, label);
      used.add(id);
    }
    function inspect(expected) {
      const n = broker.getPendingRequestCount();
      pending.push(n);
      requireValue(n === expected);
    }
    async function release() {
      const both = await bounded(Promise.all([handle.release(), handle.release()]));
      requireValue(equal(both, [undefined, undefined]) && handle.subscriptionId === null);
      bind(trace.at(-2)?.message.requestId, '$release');
      let rejected = false;
      try { handle.subscribe({snapshot() {}, update() {}}); }
      catch (error) { rejected = error.name === 'Error' && error.message === 'Subscription released'; }
      requireValue(rejected);
    }
    const control = new AbortController();
    try {
      if (reference) requireValue(broker.getRegisteredClientCount() === 0);
      handle = client.registerBrowserHost(registration, {signal: control.signal});
      handle.subscribe({snapshot: v => snapshots.push(structuredClone(v)),
        update: v => updates.push(structuredClone(v)), error: () => { errors++; }});
      const value = await bounded(handle.ready);
      stage = 'snapshot';
      bind(trace[0]?.message.requestId, '$open');
      bind(value.subscriptionId, '$owner');
      requireValue(handle.subscriptionId === value.subscriptionId && equal(snapshots, [value]));
      if (reference) {
        stage = 'request';
        requireValue(broker.getRegisteredClientCount() === 1);
        inspect(0);
        const count = mode === 'concurrent' ? 2 : 1;
        for (let n = 0; n < count; n++) {
          const requestId = 'rp13b-browser-' + mode + '-' + n;
          jobs.push(broker.execute({requestId, command: {command: 'list_tabs', args: {}}, timeoutMs: 6000})
            .then(result => { settled.push(result); return result; }));
          inspect(n + 1);
        }
        const until = Date.now() + 3500;
        while (updates.length < count && Date.now() < until) await delay(5);
        requireValue(updates.length === count && !settled.length);
        stage = 'reply';
        if (mode === 'disconnect') {
          await release();
          await bounded(jobs[0]);
          inspect(0);
        } else {
          for (let n = count - 1; n >= 0; n--) {
            const requestId = updates[n].requestId;
            const payload = mode === 'denied' || n === 1
              ? {requestId, ok: false, error: {code: 'browser_unsupported', message: '离线', retryable: false}}
              : {requestId, ok: true, result: {command: 'list_tabs', tabs: []}};
            const sent = client.sendBrowserAutomationExecuteResponse({type: 'browser.automation.execute.response', payload});
            requireValue(sent === undefined && equal(await bounded(jobs[n]), payload));
            inspect(n);
          }
        }
      }
      stage = 'release';
      if (mode !== 'disconnect') await release();
      stage = 'cleanup';
      requireValue(!errors && client.isConnected);
      if (reference) requireValue(!broker.getRegisteredClientCount() && !broker.getPendingRequestCount());
      stage = 'done';
    } catch {
      // Preserve the actual phase and messages, including candidate rejection.
      control.abort();
      if (handle) await bounded(handle.release()).catch(() => {});
      await Promise.allSettled(jobs);
    }
    const observed = JSON.parse(JSON.stringify({trace, wire, snapshots, updates, settled}, (k, v) => {
      if (typeof v !== 'string' || !['requestId', 'subscriptionId'].includes(k)) return v;
      if (v.startsWith('$')) return {invalidSymbol: true};
      return ids.get(v) ?? v;
    }));
    const sequence = trace.map(({direction, message}) => {
      const key = direction + ':' + message.type;
      return registered.has(key) ? key : direction + ':unknown';
    });
    const correlated = equal(observed, c.host_expected);
    const ok = stage === 'done' && correlated;
    const requests = trace.filter(t => t.direction === 'in').length;
    return {case_id: c.case_id, observation: {outcome: stage === 'done' ? 'ok' : 'assertion',
      correlated, sequence, assertion_ok: ok, success: ok && !reference, trace_sha256: hash(observed),
      requests, received: trace.length - requests, disk_sha256: null,
      host: {stage, pending, snapshots: snapshots.length, updates: updates.length, settled: settled.length}}};
  };
}
