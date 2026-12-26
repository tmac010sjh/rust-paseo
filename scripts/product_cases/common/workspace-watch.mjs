// Keep actual subscription identities private to this connection. Only IDs
// issued by the host (or SDK release calls) may become symbolic in a trace.
import {setTimeout as delay} from 'node:timers/promises';

const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

export function workspaceWatch() {
  const handles = new Map();
  const owners = new Map();
  const releases = new Map();
  let callbacks, wake;

  function register(ids, id, slot) {
    if (typeof id !== 'string' || !uuid.test(id) || owners.has(id) || releases.has(id)) return false;
    ids.set(id, slot);
    return true;
  }

  function normalize(value) {
    return JSON.parse(JSON.stringify(value, (key, v) => {
      if (typeof v !== 'string') return v;
      if (v.startsWith('$owner-') || v.startsWith('$release-')) return {invalidSymbol: v};
      if (key === 'subscriptionId' && owners.has(v)) return '$owner-' + owners.get(v);
      if (key === 'requestId' && releases.has(v)) return '$release-' + releases.get(v);
      return v;
    }));
  }

  function subscribe(slot, handle) {
    handles.set(slot, handle);
    const record = (type, value) => {
      callbacks.push({slot, type, value: structuredClone(value)});
      if (type === 'update') wake();
    };
    handle.subscribe({snapshot: v => record('snapshot', v), update: v => record('update', v),
      error: () => record('error', null)});
  }

  return (c, trace, wire) => {
    const {open, release, notify, active, event} = c.watch;
    const {request, response} = c.workspace;
    const update = new Promise(resolve => { wake = resolve; });
    callbacks = [];
    let valid = true;
    return {
      normalize,
      async invoke(client) {
        const {requestId, page} = request;
        if (release) {
          const handle = handles.get(release);
          if (!handle) throw new Error('missing subscription');
          const [first, second] = await Promise.all([handle.release(), handle.release()]);
          valid = register(releases, trace[0]?.message?.requestId, release) &&
            first === undefined && second === undefined && handle.subscriptionId === null;
          try {
            handle.subscribe({snapshot() {}, update() {}});
            valid = false;
          } catch (error) {
            valid &&= error.name === 'Error' && error.message === 'Subscription released';
          }
          return valid;
        }
        if (open) {
          let handle, payload;
          if (c.method === 'observeWorkspaces') {
            handle = client.observeWorkspaces({requestId, page});
            subscribe(open, handle);
          } else {
            const {subscription, ...result} = await client.fetchWorkspaces({requestId, page, subscribe: {}});
            handle = subscription;
            payload = result;
            // Attaching after ready must synchronously replay this snapshot.
            subscribe(open, handle);
          }
          const snapshot = await handle.ready;
          valid = register(owners, snapshot.subscriptionId, open) && handle.subscriptionId === snapshot.subscriptionId;
          return payload ?? snapshot;
        }
        if (response.type === 'rpc_error') {
          try { await client.fetchWorkspaces({requestId, page, subscribe: {}}); }
          catch (error) {
            const p = response.payload;
            return error.name === 'DaemonRpcError' && error.requestId === requestId &&
              error.requestType === p.requestType && error.code === p.code && error.userMessage === p.error &&
              error.message === p.error + ' requestType=' + p.requestType + ' code=' + p.code;
          }
          return false;
        }
        throw new Error('invalid watch action');
      },
      async delivered() {
        // A missing notification is a product difference, not a failed worker.
        if (notify && handles.get(notify)?.subscriptionId) {
          const stop = new AbortController();
          try { await Promise.race([update, delay(3000, null, {signal: stop.signal})]); }
          finally { stop.abort(); }
        }
      },
      evidence(project, hash) {
        const live = [];
        for (const [slot, handle] of handles) {
          const id = handle.subscriptionId;
          if (id !== null) {
            live.push(slot);
            valid &&= owners.get(id) === slot;
          }
        }
        const expected = open ? [{slot: open, type: 'snapshot', value: response.payload}] :
          event ? [{slot: notify, type: 'update', value: event}] : [];
        const summary = {
          active: live, identities: valid,
          wire_updates: wire.filter(m => m?.type === 'workspace_update').length,
          snapshots: callbacks.filter(m => m.type === 'snapshot').length,
          updates: callbacks.filter(m => m.type === 'update').length,
          callbacks_sha256: hash(normalize(project(callbacks))),
        };
        const ok = valid && hash(live) === hash(active) && summary.callbacks_sha256 === hash(expected);
        return {summary, ok};
      },
    };
  };
}
