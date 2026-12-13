#!/usr/bin/env node
// Released batch enrichment/replay contracts, memory-only, no providers/network.
import assert from 'node:assert/strict';
import {readFile, writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const base='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent';
const load=file=>import(pathToFileURL(`${base}/${file}.js`));
const {AgentTimeline}=await load('timeline/internal/agent-timeline');
const {MemoryTimelineBackend}=await load('timeline/internal/memory-backend');
const {AgentManager}=await load('agent-manager');
const {planProviderHistory}=await load('timeline/internal/provider-history');
const {AgentTimelineEntryPayloadSchema}=await import(pathToFileURL('/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/protocol/dist/messages.js'));
const publicRows=page=>page.rows.map(row=>AgentTimelineEntryPayloadSchema.parse(row));
const timestamp='2026-01-01T00:00:00Z',scope={agentId:'offline-batch'};
const cases=[];
for(const sizes of [[1,2,1],[2,3,2],[1,3,1,2]]) {
  const entries=[],groups=[];
  for(const [index,size] of sizes.entries()) {
    const startSeq=entries.length+1,providerMessageId=`native-${index}`,turnId=`turn-${index}`,members=[];
    for(let j=0;j<size;j++) {
      const id=`client-${index}-${j}`;
      entries.push({provider:'claude',timestamp,turnId,item:{type:'user_message',text:`offline ${id}`,messageId:id,clientMessageId:id}});
      members.push(id);
    }
    groups.push({startSeq,providerMessageId,turnId,members});
  }
  const timeline=new AgentTimeline(new MemoryTimelineBackend());
  await timeline.create(scope,{epoch:'offline',timestamp,entries});
  const original=publicRows(await timeline.fetch(scope,{direction:'tail',limit:0}));
  for(const group of groups) for(const member of group.members) {
    await timeline.attachProviderMessageId(scope,member,group.providerMessageId);
    await timeline.attachProviderMessageId(scope,member,group.providerMessageId);
  }
  const rows=(await timeline.readPrompts(scope)).rows;
  assert.deepEqual(publicRows(await timeline.fetch(scope,{direction:'tail',limit:0})),original);
  const provider=rows.map(row=>({provider:'claude',item:{...row.item,messageId:row.providerMessageId},providerMessageId:row.providerMessageId}));
  const plan=planProviderHistory({rows,prompts:rows.map(row=>({seqStart:row.seqStart,messageId:row.item.messageId,providerMessageId:row.providerMessageId,submitted:true})),provider});
  assert.deepEqual(plan,{kind:'unchanged'});
  const readIds=async items=>AgentManager.prototype.readProviderPromptIds.call({}, {async *streamHistory(){
    for(const item of items) yield {type:'timeline',item};
  }});
  const nativeIds=await readIds(provider.map(entry=>entry.item));
  assert.deepEqual(nativeIds,groups.map(group=>group.providerMessageId));
  const judgments=[],boundaries=[];
  for(const [groupIndex,group] of groups.entries()) for(const target of group.members) {
    // Native rewind addresses one real provider prompt. Normalize that batch to
    // one row before calling released judge/cut; map its anchors to raw receipts.
    // Released judge alone expects expanded keys, while manager folds replay IDs.
    const normalized=groups.map(g=>({...entries[g.startSeq-1],providerMessageId:g.providerMessageId}));
    const normalizedTarget=group.members[0];
    const copy=new AgentTimeline(new MemoryTimelineBackend());
    await copy.create(scope,{epoch:'offline',timestamp,entries:normalized});
    const intent=await copy.beginRewind(scope,normalizedTarget);
    for(const history of [[],...nativeIds.map((_,i)=>nativeIds.slice(0,i+1)),['foreign'],[...nativeIds,'extra'],[nativeIds[0],nativeIds[0]]]) {
      judgments.push({target,history,value:await copy.judgeRewind(scope,intent.id,history)});
    }
    for(const cut of [{kind:'at_target'},{kind:'after',retainedMessageId:null},...nativeIds.map(retainedMessageId=>({kind:'after',retainedMessageId}))]) {
      const t=new AgentTimeline(new MemoryTimelineBackend());
      await t.create(scope,{epoch:'offline',timestamp,entries:normalized});
      const i=await t.beginRewind(scope,normalizedTarget);
      await t.recordRewindCut(scope,i.id,cut);
      try {
        const c=await t.completeRewind(scope,i.id);
        boundaries.push({target,cut,retireFromSeq:groups[c.retirement.retireFromSeq-1].startSeq});
      } catch(error) {boundaries.push({target,cut,error:error.name});}
    }
    assert.equal(intent.targetSeq,groupIndex+1);
  }
  cases.push({sizes,entries,groups,nativeIds,publicPageUnchanged:true,providerHistoryPlan:plan,judgments,boundaries});
}
const output={reference:'0.21.0',scope:'Released per-receipt enrichment, provider-history bundled ID allowance and actual AgentManager adjacent-ID recovery; judge/cut normalized to one native prompt per proven batch, coordinates mapped to raw receipts. Unnormalized released judge and manager contracts differ for batches; this does not claim upstream raw helpers already resolve that ambiguity.',network:false,external_models:false,cases};
const text=JSON.stringify(output,null,2)+'\n',file=new URL('../tests/fixtures/rp-3h-v021/prompt-batch-oracle.json',import.meta.url);
if(process.argv.includes('--write')) await writeFile(file,text); else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,judgments:cases.reduce((n,c)=>n+c.judgments.length,0),boundaries:cases.reduce((n,c)=>n+c.boundaries.length,0),network:false,external_models:false}));
