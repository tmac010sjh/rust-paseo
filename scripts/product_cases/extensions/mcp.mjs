// The same read-only JSON-RPC requests over Node HTTP and the optional Rust TCP listener.
import assert from 'node:assert/strict';
import {readFileSync, statSync} from 'node:fs';
import {createHash} from 'node:crypto';
import {join} from 'node:path';
import {startReference} from './reference.mjs';
import {createInterface} from 'node:readline';
import {createConnection} from 'node:net';
import {once} from 'node:events';

const [base, version, transport, target, optIn] = process.argv.slice(2);
const home = join(process.cwd(), '.paseo');
const digest = value => createHash('sha256').update(JSON.stringify(value, (_,v) =>
  v && typeof v === 'object' && !Array.isArray(v) ? Object.fromEntries(
    Object.keys(v).sort().map(k => [k, v[k]])) : v)).digest('hex');

async function exercise() {
  assert.equal(process.env.PASEO_HOME, home);
  assert.equal(JSON.parse(readFileSync(join(base,'server/package.json'))).version,version);
  let server, socket, reader;
  try {
    if (transport === 'node') {
      const stored = JSON.parse(readFileSync(join(home,'config.json')));
      assert.equal(stored.daemon.mcp.enabled,optIn === 'on');
      server = await startReference(base,home);
    }
    const port = server ? server.port : Number(target);
    assert.ok(Number.isInteger(port) && port > 0 && port <= 65535 && port !== 6767);
    const file = join(home,'local-credential');
    assert.equal(statSync(file).mode & 0o077,0);
    const credential = readFileSync(file,'utf8').trim();
    assert.ok(credential.length > 0);
    if (transport === 'tcp') {
      socket = createConnection({host:'127.0.0.1',port});
      await once(socket,'connect');
      reader = createInterface({input:socket})[Symbol.asyncIterator]();
    }
    const rows = [];
    async function rpc(id, method, params) {
      const request = {jsonrpc:'2.0',id,method,params};
      let response, status;
      if (socket) {
        socket.write(JSON.stringify(request)+'\n');
        if (id === undefined) return;
        response = JSON.parse((await reader.next()).value);
      } else {
        let http;
        try {
          http = await fetch('http://127.0.0.1:'+port+'/mcp/agents', {method:'POST',redirect:'error',
            headers:{'Content-Type':'application/json',Accept:'application/json, text/event-stream',
              Authorization:'Bearer '+credential}, body:JSON.stringify(request),signal:AbortSignal.timeout(8000)});
        } catch (e) {
          if (!['UND_ERR_SOCKET','ECONNRESET'].includes(e.cause?.code)) throw e;
          rows.push({method,closed:true}); return;
        }
        status = http.status;
        const text = await http.text();
        if (!http.ok || id === undefined) {
          rows.push({method,status,body:digest(text)}); return;
        }
        if (http.headers.get('content-type')?.startsWith('text/event-stream')) {
          const frames = text.split(/\r?\n/).filter(line=>line.startsWith('data:') && line.slice(5).trim());
          assert.equal(frames.length,1);
          response = JSON.parse(frames[0].slice(5));
        } else response = JSON.parse(text);
      }
      assert.equal(response.id,id);
      assert.equal(response.jsonrpc,'2.0');
      if (method === 'paseo/authenticate') {
        assert.equal(response.result.authorized,true); return;
      }
      const result = response.result;
      const row = {method,id,status,call:params.name,digest:digest(response),
        ok:!!result && !response.error && !result.isError, rpcError:response.error?.code,
        unavailable:result?.structuredContent?.error?.code === 'SCHEDULE_UNAVAILABLE'};
      if (method === 'tools/list' && result) {
        row.tools = result.tools.map(t=>{
          assert.match(t.name,/^[a-zA-Z0-9_.-]+$/);
          return [t.name,digest(t)];
        });
        assert.equal(new Set(row.tools.map(t=>t[0])).size, row.tools.length);
      }
      if (params.name === 'list_schedules') row.hasSeed = JSON.stringify(response).includes('rp13l-paused');
      rows.push(row);
      return response;
    }
    if (socket) await rpc(0,'paseo/authenticate',{token:credential});
    const ready = await rpc(1,'initialize',{protocolVersion:'2025-06-18',capabilities:{},
      clientInfo:{name:'offline-tests',version:'1'}});
    if (ready?.result) {
      await rpc(undefined,'notifications/initialized',{});
      await rpc(2,'tools/list',{});
      await rpc(3,'tools/call',{name:'list_terminals',arguments:{}});
      await rpc(4,'tools/call',{name:'list_schedules',arguments:{}});
      await rpc(5,'tools/call',{name:'inspect_schedule',arguments:{id:''}});
      await rpc(6,'tools/call',{name:'list_schedules',arguments:{}});
    }
    return rows;
  } finally {
    socket?.destroy();
    await server?.close();
  }
}
try { console.log(JSON.stringify(await exercise())); }
catch (error) {
  // Do not forward peer errors, frames, or local headers.
  console.error('isolated MCP check failed at ' + (/mcp[.]mjs:([0-9]+)/.exec(error.stack)?.[1] || 'setup'));
  process.exitCode = 2;
}
