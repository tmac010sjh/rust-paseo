import { randomUUID } from 'node:crypto';
import { assertEndpoint, CompatFailure } from './harness.mjs';

// Read-only protocol evidence, separate from the original SDK's legacy Agent fallback.
// Each call owns and reaps one socket; no feature negotiation or SDK state is modified.
export async function fetchWorkspaceRecords(reference, endpoint, { localCredential } = {}, { timeoutMs = 2000 } = {}) {
  assertEndpoint(endpoint);
  let credential;
  try { credential = await localCredential?.(); }
  catch { throw new CompatFailure('WIRE_AUTH_FAILED', 'Could not read isolated wire-probe credential'); }
  const requestId = randomUUID();
  const socket = new reference.ws.WebSocket(`ws://${endpoint}/ws`, {
    handshakeTimeout: timeoutMs, maxPayload: 1024 * 1024,
  });
  const closed = new Promise((resolve) => socket.once('close', resolve));
  let timer;
  try {
    return await new Promise((resolve, reject) => {
      let greeted = false;
      let finished = false;
      function finish(error, payload) {
        if (finished) return;
        finished = true;
        clearTimeout(timer);
        if (error) reject(error);
        else resolve(payload);
      }
      const fail = (code) => finish(new CompatFailure(code, 'Isolated workspace wire probe failed'));
      function send(frame) {
        reference.protocol.WSInboundMessageSchema.parse(frame);
        socket.send(JSON.stringify(frame), (error) => { if (error) fail('WIRE_TRANSPORT_FAILED'); });
      }
      timer = setTimeout(() => fail('WIRE_TIMEOUT'), timeoutMs);
      socket.on('error', () => fail('WIRE_TRANSPORT_FAILED'));
      socket.on('close', () => fail('WIRE_DISCONNECTED'));
      socket.on('open', () => {
        try {
          send({
            type: 'hello', clientId: 'compat-read-only-wire', clientType: 'cli', protocolVersion: 1,
            ...(credential ? { auth: { kind: 'localCredential', token: credential } } : {}),
          });
        } catch { fail('WIRE_INVALID_MESSAGE'); }
      });
      socket.on('message', (data, isBinary) => {
        if (finished) return;
        try {
          if (isBinary) { fail('WIRE_INVALID_MESSAGE'); return; }
          const frame = reference.protocol.WSOutboundMessageSchema.parse(JSON.parse(data.toString('utf8')));
          if (frame.type === 'hello.rejected') { fail('WIRE_AUTH_REJECTED'); return; }
          if (frame.type !== 'session') return;
          const message = frame.message;
          if (!greeted) {
            if (message.type !== 'status' || message.payload.status !== 'server_info') {
              fail('WIRE_INVALID_HELLO'); return;
            }
            greeted = true;
            send({ type: 'session', message: { type: 'fetch_workspaces_request', requestId } });
            return;
          }
          if (message.payload?.requestId !== requestId) return;
          if (message.type === 'rpc_error') { fail('WIRE_RPC_FAILED'); return; }
          if (message.type === 'fetch_workspaces_response') finish(null, message.payload);
        } catch { fail('WIRE_INVALID_MESSAGE'); }
      });
    });
  } finally {
    clearTimeout(timer);
    socket.terminate();
    await closed;
  }
}
