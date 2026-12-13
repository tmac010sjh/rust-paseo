#!/usr/bin/env node
// Released v0.21 AgentTimeline rewind contract. All state is in memory; no
// provider/network/production data. Complete operations below test Node only.
import assert from 'node:assert/strict';
import {readFile, writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const base = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent';
const {AgentTimeline} = await import(pathToFileURL(`${base}/timeline/internal/agent-timeline.js`));
const {MemoryTimelineBackend} = await import(pathToFileURL(`${base}/timeline/internal/memory-backend.js`));
const scope = {agentId:'offline-rewind-agent'};
const timestamp = '2026-01-01T00:00:00.000Z';
const prompt = (id, {submitted = true, acknowledged = true, provider = 'claude', ...extra} = {}) => ({provider, timestamp,
  item:{type:'user_message', text:`offline ${id}`, messageId:id, ...(submitted ? {clientMessageId:`client-${id}`} : {})},
  ...(acknowledged ? {providerMessageId:`provider-${id}`} : {}), ...extra});
const answer = (id, turnId) => ({provider:'claude', timestamp, turnId, item:{type:'assistant_message', text:`offline reply ${id}`, messageId:`reply-${id}`}});
const summary = {includedItems:0, truncated:false, charCount:0, budgetChars:18000};
const switchInput = {messageId:'offline-switch', fromProvider:'claude', fromPersistence:null, fromModel:null,
  toProvider:'codex', toConfig:{provider:'codex', cwd:'/offline'}, targetPersistence:null, context:summary};
const marker = {provider:'codex', timestamp, item:{type:'provider_switch', fromProvider:'claude', toProvider:'codex',
  fromModel:null, toModel:null, fromSessionId:null, toSessionId:null, context:summary}};
const setups = [
  {name:'submitted-confirmed', before:[prompt('a'), answer('a','turn-a'), prompt('b'), answer('b','turn-b'), prompt('c'), answer('c','turn-c')]},
  {name:'unacknowledged-neighbors', before:[prompt('a'), prompt('pending',{acknowledged:false}), prompt('b'), prompt('c',{acknowledged:false})]},
  {name:'imported-provider-history', before:[prompt('a',{submitted:false,acknowledged:false}), prompt('b',{submitted:false,acknowledged:false}), prompt('c',{submitted:false,acknowledged:false})]},
  {name:'mixed-confirmation', before:[prompt('a',{submitted:false,acknowledged:false}), prompt('pending',{acknowledged:false}), prompt('b'), prompt('c')]},
  {name:'new-provider-segment', before:[prompt('old'),answer('old','turn-old')], after:[prompt('a',{provider:'codex'}), prompt('b',{provider:'codex'}), prompt('c',{provider:'codex'})]},
  {name:'empty-new-segment', before:[prompt('old')], after:[]},
  {name:'message-vs-client-vs-provider-id', before:[prompt('a'), prompt('b'), prompt('c')]},
];
async function setup(spec) {
  const backend = new MemoryTimelineBackend();
  const timeline = new AgentTimeline(backend);
  await timeline.create(scope,{epoch:'offline-epoch',entries:spec.before,timestamp});
  if (spec.after) {
    const intent = await timeline.beginProviderSwitch(scope,switchInput);
    await timeline.commitProviderSwitch(scope,intent.id,{markerEntry:marker});
    await timeline.completeProviderSwitch(scope,intent.id);
    // append() models provider history and infers providerMessageId for imported
    // submitted prompts; all explicit IDs here are already recorded.
    await timeline.append(scope,spec.after);
  }
  return {timeline,backend};
}
const head = async timeline => {
  const h = await timeline.describe(scope);
  const r = h.rewind;
  return {seq:h.seq,size:h.size,retirementCount:h.retirementCount,activeSegmentStartSeq:h.activeSegmentStartSeq,
    rewind:r ? {messageId:r.messageId,targetSeq:r.targetSeq,...(r.cut ? {cut:r.cut}: {})} : null,
    providerSwitchOpen:h.providerSwitch !== null};
};
async function outcome(fn) {
  try { return {value:await fn()}; }
  catch (error) { return {error:error.name}; }
}
const reservations = [];
for (const spec of setups) {
  for (const target of ['a','b','old','client-b','provider-b','missing']) {
    const {timeline} = await setup(spec);
    let intent;
    const steps = [];
    async function step(op,args,fn) {
      steps.push({op,args,...await outcome(fn),head:await head(timeline)});
    }
    await step('begin',{messageId:target},async()=>{
      intent = await timeline.beginRewind(scope,target);
      return {messageId:intent.messageId,targetSeq:intent.targetSeq};
    });
    if (intent) {
      await step('begin',{messageId:'missing'},()=>timeline.beginRewind(scope,'missing'));
      await step('cut',{intent:'wrong',cut:{kind:'at_target'}},()=>timeline.recordRewindCut(scope,'wrong',{kind:'at_target'}));
      for (const cut of [{kind:'at_target'}, {kind:'after',retainedMessageId:'provider-a'}, {kind:'after',retainedMessageId:null}]) {
        await step('cut',{intent:'current',cut},async()=>{
          const r=await timeline.recordRewindCut(scope,intent.id,cut);
          return r ? {messageId:r.messageId,targetSeq:r.targetSeq,cut:r.cut}:null;
        });
      }
      await step('abandon',{intent:'wrong'},async()=>{await timeline.abandonRewind(scope,'wrong');return null;});
      await step('abandon',{intent:'current'},async()=>{await timeline.abandonRewind(scope,intent.id);return null;});
      await step('cut',{intent:'current',cut:{kind:'at_target'}},()=>timeline.recordRewindCut(scope,intent.id,{kind:'at_target'}));
      await step('abandon',{intent:'current'},async()=>{await timeline.abandonRewind(scope,intent.id);return null;});
    }
    reservations.push({setup:spec.name,target,steps});
  }
}
const judgments = [];
const boundaries = [];
for (const spec of setups) {
  for (const target of ['a','b','c']) {
    const {timeline} = await setup(spec);
    const opened = await outcome(()=>timeline.beginRewind(scope,target));
    if (opened.error) continue;
    const intent = opened.value;
    const active = (await timeline.readPrompts(scope)).rows.filter(r=>r.seqStart>(spec.after ? spec.before.length+1:0));
    const known = active.filter(r=>r.item.clientMessageId===undefined || r.providerMessageId).map(r=>r.providerMessageId ?? r.item.messageId);
    const histories = [[],...known.map((_,i)=>known.slice(0,i+1)),['absent'],[...known,'extra'],[...known].reverse(),['client-a']];
    for (const history of histories) judgments.push({setup:spec.name,target,history,value:await timeline.judgeRewind(scope,intent.id,history)});
    judgments.push({setup:spec.name,target,history:[],intent:'wrong',value:await timeline.judgeRewind(scope,'wrong',[])});
    for (const cut of [null,{kind:'at_target'}, {kind:'after',retainedMessageId:null},
      ...['provider-a','provider-b','provider-c','a','b','c','client-a','absent'].map(retainedMessageId=>({kind:'after',retainedMessageId}))]) {
      const {timeline:copy} = await setup(spec);
      const copyIntent = await copy.beginRewind(scope,target);
      if (cut) await copy.recordRewindCut(scope,copyIntent.id,cut);
      const completed = await outcome(()=>copy.completeRewind(scope,copyIntent.id));
      boundaries.push({setup:spec.name,target,cut,...(completed.error ? {error:completed.error} : {retireFromSeq:completed.value.retirement.retireFromSeq})});
    }
  }
}
// Node-only committed retirement and pagination vectors for the next stage.
// Frozen separately so the Rust reservation stage makes no completion claim.
const retirements = [];
for (const target of ['a','b','c']) {
  const spec = setups[0];
  const {timeline} = await setup(spec);
  const intent = await timeline.beginRewind(scope,target);
  await timeline.recordRewindCut(scope,intent.id,{kind:'at_target'});
  const committed = await timeline.completeRewind(scope,intent.id);
  const pages = [];
  const h = await timeline.describe(scope);
  for (const direction of ['tail','after','before']) {
    for (const seq of [0,2,h.seq]) {
      const options = {direction,limit:2,...(direction==='tail' ? {} : {cursor:{epoch:h.epoch,seq}})};
      const result = await timeline.fetch(scope,options);
      pages.push({options,result});
    }
  }
  retirements.push({setup:spec.name,target,retirement:committed.retirement,retiredSeqs:committed.retiredRows.map(r=>r.seqStart),head:await head(timeline),pages});
}
const output = {reference:'0.21.0',scope:'released AgentTimeline + memory backend rewind reservations, recovery evidence, cuts, Node-only completed retirements/pages',
  network:false,external_models:false,setups,reservations,judgments,boundaries,retirements};
const text = JSON.stringify(output,null,2)+'\n';
const file = new URL('../tests/fixtures/rp-3h-v021/rewind-oracle.json',import.meta.url);
if (process.argv.includes('--write')) await writeFile(file,text); else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,reservations:reservations.length,reservation_steps:reservations.reduce((n,r)=>n+r.steps.length,0),judgments:judgments.length,boundaries:boundaries.length,
  node_only_retirements:retirements.length,node_only_pages:retirements.reduce((n,r)=>n+r.pages.length,0),network:false,external_models:false}));
