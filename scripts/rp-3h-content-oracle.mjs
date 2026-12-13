#!/usr/bin/env node
// Read-only released helper: fixtures contain compact recipes and output digests only.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {readFile, writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const base='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent';
const {limitAgentTimelineItemContent:limit}=await import(pathToFileURL(`${base}/agent-timeline-content.js`));
const legacyBase='/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/server/dist/server/server/agent';
const {limitAgentTimelineItemContent:legacyLimit}=await import(pathToFileURL(`${legacyBase}/agent-timeline-content.js`));
const repeat=(text,count)=>({$repeat:text,count});
const array=(value,count)=>({$array:value,count});
const definitions=[
 {name:'small-core-item',input:{type:'assistant_message',messageId:'stable',text:'hello 中🦀'}},
 ...[262000,262100,262144,262145,300000,2*1024*1024].map(n=>({name:`assistant-ascii-${n}`,input:{type:'assistant_message',messageId:'stable',text:repeat('x',n)}})),
 {name:'reasoning-merged',input:{type:'reasoning',text:repeat('r',300000)}},
 {name:'user-large',input:{type:'user_message',messageId:'u',text:repeat('q',300000)}},
 ...[65000,65536,100000].map(n=>({name:`tool-ascii-${n}`,input:{type:'tool_call',callId:'c',name:'shell',status:'completed',error:null,detail:{type:'unknown',input:{command:'offline'},output:repeat('o',n)}}})),
 {name:'data-url-dropped',input:{type:'assistant_message',text:repeat('data:png,',40000)}},
 {name:'non-prefix-data-kept',input:{type:'assistant_message',text:repeat(' data:',50000)}},
 {name:'emoji-surrogate-boundary',input:{type:'assistant_message',text:repeat('🦀',160000)}},
 {name:'multibyte-units',input:{type:'assistant_message',text:repeat('中',300000)}},
 {name:'balanced-long-strings',input:{type:'tool_call',callId:'c',name:'shell',status:'failed',error:repeat('e',30000),detail:{type:'unknown',input:{body:repeat('a',50000),path:repeat('p',1024)},output:repeat('b',100000)}}},
 {name:'typed-array-drops-without-marker',input:{type:'tool_call',callId:'c',name:'shell',status:'completed',error:null,detail:{type:'unknown',input:null,output:array('entry',14000)}}},
 {name:'short-strings-array',input:{type:'assistant_message',text:'short',extra:array(repeat('a',1024),400)}},
 {name:'object-array-remainder',input:{type:'tool_call',callId:'c',name:'shell',status:'completed',error:null,detail:{type:'unknown',input:array({key:repeat('s',1500),value:42},160),output:repeat('t',100000)}}},
 {name:'wide-object-retains-keys',input:{type:'assistant_message',text:'short',extra:{$wide:9000,value:'v'}}},
 ...[63,64,65,66].map(n=>({name:`depth-${n}`,input:{type:'tool_call',callId:'c',name:'shell',status:'completed',error:null,detail:{$depth:n,value:'leaf'}}})),
 {name:'escaped-text-counts-units',input:{type:'assistant_message',text:repeat('\u0000"\\\n',80000)}},
 {name:'id-and-query-retained',input:{type:'tool_call',callId:repeat('i',1024),name:'shell',status:'completed',error:null,detail:{type:'unknown',input:{path:repeat('p',1000),query:repeat('q',1024)},output:repeat('o',100000)}}},
 {name:'numeric-key-order',input:{type:'tool_call',callId:'c',name:'shell',status:'completed',error:null,detail:{type:'unknown',input:{'20':array('a',5000),'3':array('b',5000),'01':array('c',5000)},output:repeat('d',90000)}}},
 {name:'marker-kb-half-rounds-up',input:{type:'assistant_message',text:{$data:307456}}},
 {name:'marker-mb-half-rounds-up',input:{type:'assistant_message',text:{$data:2359296}}},
 {name:'negative-string-availability',input:{type:'tool_call',callId:'c',name:'shell',status:'completed',error:null,detail:{type:'unknown',input:array(repeat('s',1100),3000),output:null}}},
 {name:'array-index-boundaries',input:{type:'tool_call',callId:'c',name:'shell',status:'completed',error:null,detail:{type:'unknown',input:{'4294967295':array('a',5000),'4294967294':array('b',5000),'00':array('c',5000),'0':array('d',5000)},output:repeat('e',90000)}}},
];
function expand(v){
 if(Array.isArray(v))return v.map(expand);
 if(v&&typeof v==='object'){
  if('$data'in v)return 'data:'+'x'.repeat(v.$data-5);
  if('$repeat'in v)return v.$repeat.repeat(v.count);
  if('$array'in v)return Array.from({length:v.count},()=>expand(v.$array));
  if('$depth'in v){let out=expand(v.value);for(let i=0;i<v.$depth;i++)out={nested:out};return out;}
  if('$wide'in v)return Object.fromEntries(Array.from({length:v.$wide},(_,i)=>[`key-${i}`,expand(v.value)]));
  return Object.fromEntries(Object.entries(v).map(([k,x])=>[k,expand(x)]));
 }
 return v;
}
const stable=v=>Array.isArray(v)?v.map(stable):v&&typeof v==='object'?Object.fromEntries(Object.keys(v).sort().map(k=>[k,stable(v[k])])):typeof v==='string'?v.toWellFormed():v;
const digest=v=>createHash('sha256').update(JSON.stringify(stable(v))).digest('hex');
const cases=definitions.map(def=>{
 const item=expand(def.input), before=digest(item), output=limit(item);
 assert.equal(digest(item),before,'helper mutated input');
 assert.equal(digest(legacyLimit(item)),digest(output),'v0.18.2 helper differs');
 assert.equal(digest(legacyLimit(legacyLimit(item))),digest(limit(output)),'v0.18.2 second pass differs');
 return {...def,result:{inputSha256:before,outputSha256:digest(output),secondPassSha256:digest(limit(output)),unchanged:output===item,normalizedOutputBytes:Buffer.byteLength(JSON.stringify(stable(output)),'utf8')}};
});
const helperSha256=createHash('sha256').update(await readFile(`${base}/agent-timeline-content.js`)).digest('hex');
assert.equal(createHash('sha256').update(await readFile(`${legacyBase}/agent-timeline-content.js`)).digest('hex'),helperSha256);
const output={reference:'0.21.0',legacy_reference:'0.18.2',helper_sha256:helperSha256,network:false,external_models:false,scope:'unmodified limitAgentTimelineItemContent from both releases; lone UTF-16 surrogates normalized to U+FFFD for legal Rust strings; no plugin execution',cases};
const text=JSON.stringify(output,null,2)+'\n';
const file=new URL('../tests/fixtures/rp-3h-v021/content-oracle.json',import.meta.url);
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,network:false,external_models:false}));
