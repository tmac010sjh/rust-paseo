#!/usr/bin/env node
// Verify Rust-created forks using the real released SDK's public replay reader.
// Only synthetic transcripts are accepted by this test harness; no query/model.
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
import {publishedPromptIds} from './rp-3h-claude-history-oracle.mjs';
const sdk='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@anthropic-ai/claude-agent-sdk/sdk.mjs';
const {getSessionMessages}=await import(pathToFileURL(sdk));
const fixture=JSON.parse(await readFile('tests/fixtures/rp-3h-v021/claude-fork-oracle.json','utf8'));
const jobs=JSON.parse(await readFile(process.argv[2],'utf8'));
const out=[];
for(const job of jobs){
 const entries=(await readFile(job.path,'utf8')).trim().split('\n').filter(Boolean).map(s=>JSON.parse(s));
 const originals=new Map(entries.filter(e=>e.forkedFrom).map(e=>[e.uuid,e.forkedFrom.messageUuid]));
 const normalize=value=>{
  if(Array.isArray(value))return value.map(normalize);
  if(value&&typeof value==='object')return Object.fromEntries(Object.entries(value).map(([k,v])=>[k,normalize(v)]));
  if(value===job.sessionId)return '@fork-session';
  if(originals.has(value))return `@message:${originals.get(value)}`;
  if(typeof value==='string'&&entries.some(e=>!e.forkedFrom&&e.uuid===value))return '@metadata-uuid';
  if(typeof value==='string'&&/^\d{4}-\d\d-\d\dT/.test(value)&&value!=='2026-01-01T00:00:00.000Z')return '@fork-time';
  return value;
 };
 const served=await getSessionMessages(job.sessionId,{sessionStore:{load:async()=>entries}});
 const expected=fixture.cases.find(c=>c.input.name===job.name).output;
 assert.deepEqual(normalize(served),expected.servedMessages,job.name);
 assert.deepEqual(normalize(await publishedPromptIds(job.path)),expected.providerPromptIds,job.name);
 out.push({case:job.name,messages:served.length,passed:true});
}
console.log(JSON.stringify({passed:true,external_models:false,network:false,cases:out}));
