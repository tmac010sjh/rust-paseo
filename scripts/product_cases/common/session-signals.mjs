// The final ping bounds a one-way observation. It is never the operation's reply.
import {isDeepStrictEqual as equal} from 'node:util';
import {setTimeout as delay} from 'node:timers/promises';

function invoke(client, method, p) {
  switch (method) {
    case 'sendHeartbeat': return client.sendHeartbeat(p);
    case 'abortRequest': return client.abortRequest();
    case 'audioPlayed': return client.audioPlayed(p.id);
    case 'cancelDictationStream': return client.cancelDictationStream(p.dictationId);
    case 'sendDictationStreamChunk': return client.sendDictationStreamChunk(p.dictationId, p.seq, p.audio, p.format);
    case 'finishDictationStream': return client.finishDictationStream(p.dictationId, p.finalSeq);
    case 'sendBrowserAutomationExecuteResponse':
      return client.sendBrowserAutomationExecuteResponse({type: 'browser.automation.execute.response', ...p});
    case 'respondToPermission': return client.respondToPermission(p.agentId, p.requestId, p.response);
    case 'respondToPermissionAndWait':
      return client.respondToPermissionAndWait(p.agentId, p.requestId, p.response, 3000);
    default: throw new Error('unknown signal');
  }
}

async function submit(client, {method, signal}) {
  // A fire-and-forget call returning undefined need not imply a silent daemon.
  let timer, release;
  const observed = new Promise(resolve => {
    if (signal.reply && signal.result === 'void') release = client.subscribeRawMessages(() => resolve());
    else resolve();
  });
  async function call() {
    try {
      const result = await invoke(client, method, signal.params);
      await observed;
      return result === undefined ? 'void' : 'other';
    } catch (error) {
      const p = signal.reply?.payload;
      if (signal.result === 'stream-error' && error.name === 'Error' && error.message === p.error)
        return 'stream-error';
      if (signal.result === 'rpc-error' && error.name === 'DaemonRpcError' && error.requestId === p.requestId &&
          error.requestType === p.requestType && error.code === p.code && error.userMessage === p.error &&
          error.message === p.error + ' requestType=' + p.requestType + ' code=' + p.code) return 'rpc-error';
      return 'other';
    }
  }
  try {
    return await Promise.race([call(), new Promise(resolve => { timer = setTimeout(resolve, 3500, 'timeout'); })]);
  } finally { clearTimeout(timer); release?.(); }
}

function checkBarrier(requestId, before, after, result, trace, wire) {
  if (!result || ![result.clientSentAt, result.serverReceivedAt, result.serverSentAt, result.rttMs]
    .every(Number.isSafeInteger)) return false;
  const {clientSentAt, serverReceivedAt, serverSentAt, rttMs} = result;
  const payload = {requestId, clientSentAt, serverReceivedAt, serverSentAt};
  const ping = {type: 'ping', requestId, clientSentAt};
  const pong = {type: 'pong', payload};
  const pingAt = trace.findIndex(t => t.direction === 'in' && equal(t.message, ping));
  const pongAt = trace.findIndex(t => t.direction === 'out' && equal(t.message, pong));
  const raw = wire.find(t => equal(t, pong));
  if (!(before <= clientSentAt && clientSentAt <= serverReceivedAt && serverReceivedAt === serverSentAt &&
        serverSentAt <= clientSentAt + rttMs && clientSentAt + rttMs <= after &&
        equal(result, {...payload, rttMs}) && raw && pingAt >= 0 && pongAt > pingAt)) return false;
  // The exact echo, field types and order are verified before clock replacement.
  trace[pingAt].message.clientSentAt = '$sent';
  for (const item of [raw, trace[pongAt].message]) {
    item.payload = {requestId, clientSentAt: '$sent', serverReceivedAt: '$received', serverSentAt: '$received'};
  }
  return true;
}

export async function signalStep(client, c, trace, wire, registered, jsonHash) {
  const {signal} = c;
  const result = await submit(client, c);
  const before = Date.now();
  const pong = await client.ping({requestId: signal.barrier, timeoutMs: 5000}).catch(() => null);
  const after = Date.now();
  // Keep recording for another turn after pong, including late errors from a separate handler.
  await delay(40);
  const barrier = client.isConnected && checkBarrier(signal.barrier, before, after, pong, trace, wire);
  const aligned = equal(wire, trace.filter(t => t.direction === 'out').map(t => t.message));
  const expected = [{direction: 'in', message: signal.request}];
  if (signal.reply) expected.push({direction: 'out', message: signal.reply});
  const correlated = barrier && aligned && equal(trace.slice(0, -2), expected) &&
    trace.at(-2).message.type === 'ping' && trace.at(-1).message.type === 'pong';
  const sequence = trace.map(({direction, message}) => {
    const key = direction + ':' + message.type;
    return registered.has(key) ? key : direction + ':unknown';
  });
  const requests = trace.filter(t => t.direction === 'in').length;
  const outcome = result === signal.result ? 'ok' : 'assertion';
  return {case_id: c.case_id, observation: {outcome, correlated, sequence,
    assertion_ok: correlated && outcome === 'ok', success: false,
    signal: {result, barrier, aligned, wire_count: wire.length},
    trace_sha256: jsonHash({trace, wire}), disk_sha256: null, requests, received: trace.length - requests}};
}
