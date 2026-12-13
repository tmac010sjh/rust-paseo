#!/usr/bin/env node
// Released child fetch selection and Session envelope, offline in-memory oracle.
import assert from 'node:assert/strict';
import {readFile, writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const protocol = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/protocol/dist/messages.js';
const {ProviderSubagentTimelineRequestMessageSchema, AgentTimelineItemPayloadSchema} = await import(pathToFileURL(protocol));
const base = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server';
const {Session} = await import(pathToFileURL(`${base}/session.js`));
const {AgentTimeline} = await import(pathToFileURL(`${base}/agent/timeline/internal/agent-timeline.js`));
const {MemoryTimelineBackend} = await import(pathToFileURL(`${base}/agent/timeline/internal/memory-backend.js`));
const {ProviderSubagentStore} = await import(pathToFileURL(`${base}/agent/provider-subagents/store.js`));
const timestamp = '2026-01-01T00:00:00.000Z', parent = '00000000-0000-4000-8000-000000000123';
const entries = [
  {type:'user_message', messageId:'first', text:'offline child'},
  {type:'assistant_message', messageId:'answer', text:'one'},
  {type:'assistant_message', messageId:'answer', text:'two'},
  {type:'tool_call', callId:'tool', name:'offline', status:'running', error:null, detail:{type:'unknown', input:{offline:true}, output:null}},
  {type:'user_message', messageId:'second', text:'next'},
  {type:'tool_call', callId:'tool', name:'offline', status:'completed', error:null, detail:{type:'unknown', input:{offline:true}, output:'done'}},
  {type:'assistant_message', text:'final'},
  {type:'reasoning', text:'think'},
  {type:'reasoning', text:'more'},
  {type:'notification', level:'info', message:'offline notice'},
];
const cases = [];
for (const variant of ['populated','empty','descriptorless','retired','unknown','missing-parent','internal-parent']) {
  const timeline = new AgentTimeline(new MemoryTimelineBackend()), store = new ProviderSubagentStore(timeline);
  const events = variant === 'unknown' || variant.endsWith('-parent') ? [] : [
    ...(variant === 'descriptorless' ? [] : [{type:'upsert', id:'child', timestamp, toolCallId:'spawn'}]),
    ...(variant === 'empty' ? [] : entries.map(item => ({type:'timeline', id:'child', timestamp, item}))),
  ];
  for (const event of events) {
    if (event.type === 'timeline') AgentTimelineItemPayloadSchema.parse(event.item);
    await store.apply(parent, 'claude', event);
  }
  if (variant === 'retired') {
    await timeline.create({agentId:parent}, {epoch:'parent-epoch',timestamp,entries:[
      {timestamp,provider:'claude',item:{type:'user_message',messageId:'target',text:'offline'}},
      {timestamp,provider:'claude',item:{type:'tool_call',callId:'spawn',name:'offline',status:'completed',error:null,detail:{type:'unknown',input:null,output:null}}},
    ]});
    const intent = await timeline.beginRewind({agentId:parent}, 'target');
    await timeline.recordRewindCut({agentId:parent}, intent.id, {kind:'at_target'});
    await timeline.completeRewind({agentId:parent}, intent.id);
  }
  const epoch = events.length ? (await store.fetchTimeline(parent, 'child', {limit:0})).epoch : 'absent';
  const options = [{}, {limit:0}, {limit:1}, {limit:3},
    ...['after','before','tail'].flatMap(direction => [0,2,4,6,10,99].map(seq => ({direction,limit:2,cursor:{epoch,seq}}))),
    {cursor:{epoch,seq:3}}, {direction:'after',cursor:{epoch,seq:0,retirementCount:1}},
    {direction:'before',limit:1,cursor:{epoch:'stale',seq:3}},
  ];
  for (const projected of [true,false]) for (const [index, option] of options.entries()) {
    const request = ProviderSubagentTimelineRequestMessageSchema.parse({type:'agent.provider_subagents.timeline.get.request',requestId:`${variant}-${projected}-${index}`,
      parentAgentId:parent,subagentId:'child',...option});
    let expected;
    await Session.prototype.handleProviderSubagentTimelineRequest.call({
      loadProviderSubagentParent:async () => {
        if (variant === 'missing-parent') throw new Error(`Agent not found: ${parent}`);
        if (variant === 'internal-parent') throw new Error(`Unknown agent '${parent}'`);
      },
      agentManager:{getProviderSubagent:(p,c) => store.get(p,c),fetchProviderSubagentTimeline:(p,c,o) => store.fetchTimeline(p,c,o)},
      supports:() => projected,
      supportsTimelineItem:item => item.type !== 'notification',
      emitForSource:message => {expected = message;},
    }, request);
    const normalize = value => {
      if (Array.isArray(value)) return value.map(normalize);
      if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value).map(([k,v]) =>
        [k, k === 'epoch' && v === epoch ? 'child-epoch' : normalize(v)]));
      return value;
    };
    expected = normalize(expected);
    if (!projected && expected.payload.error === null) expected.payload.rows[0].timestamp = timestamp;
    cases.push({variant,events,projected,request:normalize(request),expected});
  }
}
const report = {reference:'0.21.0',reference_prd:'docs/prd/rp-3h-latest-v021-compat.md §61',timestamp,
  scope:'Released child timeline envelopes/projection/cursors/legacy placeholder; no native ingest or feature declaration',
  network:false,external_models:false,production_access:false,cases};
const file = new URL('../tests/fixtures/rp-3h-v021/child-pages-oracle.json', import.meta.url);
const text = JSON.stringify(report) + '\n';
if (process.argv.includes('--write')) await writeFile(file, text); else assert.equal(await readFile(file, 'utf8'), text);
console.log(JSON.stringify({passed:true,cases:cases.length,network:false,external_models:false,production_access:false}));
