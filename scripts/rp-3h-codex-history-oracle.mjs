#!/usr/bin/env node
// Released history reader + item mapper + prompt index; fake RPC, no model/daemon.
import assert from 'node:assert/strict';
import {readFile, writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
import {createHash} from 'node:crypto';
import path from 'node:path';
const root='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server';
const base=`${root}/dist/server/server/agent/providers`;
const {readCodexThreadHistory}=await import(pathToFileURL(`${base}/codex/thread-history.js`));
const {AgentManager}=await import(pathToFileURL(`${root}/dist/server/server/agent/agent-manager.js`));
const {threadItemToTimeline,CodexAppServerAgentSession}=await import(pathToFileURL(`${base}/codex-app-server-agent.js`));
const version=JSON.parse(await readFile(`${root}/package.json`,'utf8')).version;
assert.equal(version,'0.21.0');
const user=(id,type='userMessage')=>({type,id,content:[{type:'text',text:'synthetic body excluded from output'}]});
const basic=[{id:'t1',items:[user('m1')]},{id:'t2',items:[user('m2'),user('m3')]}];
const legacy=(name,value)=>({name,metadata:{thread:{}},legacy:value});
const paged=(name,pages)=>({name,metadata:{thread:{historyMode:'paginated'}},pages});
const row=(id,turnId='t1')=>({turnId,item:user(id)});
const cases=[
 legacy('legacy-mode-default',{thread:{turns:basic}}),
 {...legacy('explicit-legacy',{thread:{turns:basic}}),metadata:{thread:{historyMode:'legacy'}}},
 legacy('legacy-null-response',null),legacy('legacy-array-response',[]),legacy('legacy-scalar-response',42),
 legacy('thread-default',{}),legacy('turns-default',{thread:{}}),legacy('items-default',{thread:{turns:[{}, {id:'empty'}]}}),
 legacy('thread-null',{thread:null}),legacy('turns-null',{thread:{turns:null}}),legacy('turns-object',{thread:{turns:{}}}),
 legacy('turn-null',{thread:{turns:[null]}}),legacy('turn-primitive',{thread:{turns:[42]}}),
 legacy('turn-id-null',{thread:{turns:[{id:null}]}}),legacy('turn-id-number',{thread:{turns:[{id:42}]}}),
 legacy('items-null',{thread:{turns:[{items:null}]}}),legacy('items-object',{thread:{turns:[{items:{}}]}}),
 legacy('unknown-items',{thread:{turns:[{id:'t1',items:[null,42,'text',[],{}, {type:'agentMessage',id:'assistant',text:'ignored'},user('m1')]}]}}),
 legacy('unusable-prompt-ids',{thread:{turns:[{items:[user(null),user(42),user(''),{type:'userMessage'},user('m1')]}]}}),
 legacy('capitalized-alias',{thread:{turns:[{id:'t1',items:[user('m1','UserMessage')]}]}}),
 legacy('opaque-whitespace-ids',{thread:{turns:[{id:' t1 ',items:[user(' m1 ')]}]}}),
 legacy('whitespace-only-id',{thread:{turns:[{id:'t1',items:[user('   ')]}]}}),
 legacy('empty-turn-id',{thread:{turns:[{id:'',items:[user('m1')]}]}}),
 legacy('nonadjacent-duplicates',{thread:{turns:[{id:'t1',items:[user('m1'),user('m1'),user('m2'),user('m1'),user('m3'),user('m1')]}]}}),
 legacy('duplicate-turn-update',{thread:{turns:[{items:[user('m1'),user('m2')]},{id:'t2',items:[user('m1')]},{id:'t3',items:[user('m1')]},{items:[user('m1')]}]}}),
 paged('two-pages',[{data:[row('m1')],nextCursor:'next'},{data:[row('m2','t2'),row('m3','t2')],nextCursor:null}]),
 paged('cursor-default',[{data:[row('m1')]}]),paged('empty-cursor',[{data:[row('m1')],nextCursor:''},{data:[row('m2')]}]),
 paged('repeat-cursor',[{data:[row('m1')],nextCursor:'same'},{data:[row('m2')],nextCursor:'same'}]),
 paged('repeat-empty-cursor',[{data:[row('m1')],nextCursor:''},{data:[row('m2')],nextCursor:''}]),
 paged('page-null-cursor',[{data:[row('m1')],nextCursor:null}]),paged('cursor-number',[{data:[],nextCursor:42}]),
 paged('data-missing',[{}]),paged('data-null',[{data:null}]),paged('row-null',[{data:[null]}]),
 paged('missing-item',[{data:[{turnId:'t1'}]}]),paged('unknown-item',[{data:[{turnId:'t1',item:null},row('m1')]}]),
 paged('missing-turn-id',[{data:[{item:user('m1')}]}]),paged('null-turn-id',[{data:[{turnId:null,item:user('m1')}]}]),
 paged('timestamp-shape',[{data:[{...row('m1'),startedAtMs:'invalid'}]}]),
 paged('timestamps-null',[{data:[{...row('m1'),startedAtMs:null,completedAtMs:1000}]}]),
 paged('duplicate-page-turn-update',[{data:[row('m1',''),row('m2','t2')],nextCursor:'next'},{data:[row('m1','t3'),row('m2','')]}]),
 {...legacy('metadata-error',{}),failAt:0},
 {...legacy('legacy-error',{thread:{turns:basic}}),failAt:1},
 {...paged('later-page-error',[{data:[row('m1')],nextCursor:'next'},{data:[row('m2')]}]),failAt:2},
 ...[null,42,'future'].map((mode,index)=>({...legacy(`bad-mode-${index}`,{}),metadata:{thread:{historyMode:mode}}})),
 ...[{}, {thread:null}, {thread:42}].map((metadata,index)=>({...legacy(`bad-metadata-${index}`,{}),metadata})),
];
const results=[];
for(const input of cases){
 const calls=[];let page=0,prompts=null,replayPromptIds=null,error=false;
 const timeline=[];
 const client={async request(method,params){
  const count=calls.length;calls.push(JSON.parse(JSON.stringify({method,params})));
  if(input.failAt===count)throw new Error('synthetic RPC failure');
  if(method==='thread/read')return structuredClone(params.includeTurns?input.legacy:input.metadata);
  assert.equal(method,'thread/items/list');
  assert(page<input.pages.length,'reader exceeded fake history pages');
  return structuredClone(input.pages[page++]);
 }};
 const index=Object.create(CodexAppServerAgentSession.prototype);
 index.userMessageTurnIndexes=new Map();index.userMessageTurnIds=[];index.userMessageProviderTurnIds=new Map();
 try{
  const history=await readCodexThreadHistory(client,'source');
  for await(const row of history.rows){
   const item=await threadItemToTimeline(row.item,{cwd:'/isolated/project'});
   if(item?.type==='user_message'){
    index.rememberCodexUserMessageTurn(item.messageId,row.turnId);
    timeline.push({type:'timeline',provider:'codex',item});
   }
  }
  prompts=index.codexUserMessageTurns().list();
  replayPromptIds=await AgentManager.prototype.readProviderPromptIds.call({}, {async *streamHistory(){yield* timeline;}});
 }catch{error=true;}
 results.push({input,output:{calls,prompts,replayPromptIds,error}});
}
const sources=['codex/thread-history.js','codex-app-server-agent.js','../agent-manager.js'];
const sourceHashes=Object.fromEntries(await Promise.all(sources.map(async name=>[name,createHash('sha256').update(await readFile(path.resolve(base,name))).digest('hex')])));
const output={schema_version:1,reference:version,sourceHashes,scope:'released native prompt index and manager replay IDs; fake read-only transport, no manager mutation claim',network:false,external_models:false,cases:results};
const file=path.resolve('tests/fixtures/rp-3h-v021/codex-history-oracle.json');
if(process.argv.includes('--write'))await writeFile(file,JSON.stringify(output,null,2)+'\n');
else assert.deepEqual(output,JSON.parse(await readFile(file,'utf8')));
console.log(JSON.stringify({passed:true,cases:results.length,reference:version}));
