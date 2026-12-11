#!/usr/bin/env node
// Read-only v0.21 helper oracle, using only in-memory synthetic records.
import assert from 'node:assert/strict';
import {readFile, writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const root = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
assert.equal(JSON.parse(await readFile(`${root}/server/package.json`, 'utf8')).version, '0.21.0');
const {listArchivedWorkspaces} = await import(pathToFileURL(`${root}/server/dist/server/server/workspace-archive-list.js`));
const {scoreTextFields} = await import(pathToFileURL(`${root}/protocol/dist/search/text-match.js`));
const projects = [{projectId:'p',displayName:'Project Fixture',customName:null,rootPath:'/tmp/oracle',kind:'non_git',createdAt:'2025-01-01',updatedAt:'2025-01-01',archivedAt:null}];
const workspace = (id, at, extra={}) => ({workspaceId:id,projectId:'p',displayName:id,title:null,branch:null,archivedAt:at,background:false,cwd:`/tmp/oracle/${id}`,kind:'directory',createdAt:'2025-01-01',updatedAt:'2025-01-01',...extra});
const workspaces = [workspace('orphan','2026-01-06',{projectId:'removed'}),workspace('background','2026-01-05',{background:true}),workspace('z','2026-01-04',{title:'Zeta'}),workspace('b','2026-01-03',{title:'Beta'}),workspace('a','2026-01-03',{title:'Alpha'}),workspace('old','2026-01-01',{branch:'ancient-branch'}),workspace('active',null)];
const agent = (id,workspaceId,title,lastUserMessageAt,extra={}) => ({id,workspaceId,title,lastUserMessageAt,createdAt:'2025-01-01',updatedAt:'2099-01-01',cwd:'/tmp/oracle',provider:'pi',lastStatus:'closed',archivedAt:'2026-01-03',labels:{},metadata:{},...extra});
const agents = [agent('b-latest','b','latest conversation','2026-01-20'),...[1,2,3,4,5,6].map(n=>agent(`b-${n}`,'b','needle',`2026-01-1${n}`)),agent('internal','b','needle','2026-02-01',{internal:true}),agent('hidden-agent','b','needle','2026-03-01',{background:true}),agent('bg-agent','background','background conversation','2026-01-20',{background:true})];
const requests = [{limit:2},{limit:200},{limit:1,includeBackground:true},{limit:1,workspaceId:'old'},{limit:1,query:'needle'},{limit:1,query:'Beta'},{limit:1,query:'ancient-branch'},{limit:1,query:'not-present-unique-value'},{limit:1,workspaceId:'orphan'},{limit:1,query:'nedle'},{limit:1,query:'nedele'},{limit:1,query:'Beta Fixture'},{limit:1,query:'bta'},{limit:1,query:'aPrloh'},{limit:1,query:'neelde'}];
const archives = [];
for (const request of requests) {
 const output = await listArchivedWorkspaces({request,dependencies:{listProjects:async()=>projects,listWorkspaces:async()=>workspaces,agentStorage:{listByWorkspaces:async ids=>agents.filter(a=>ids.includes(a.workspaceId))}}});
 archives.push({name:JSON.stringify(request),request,output});
}
const search=[];
for (const query of ['','needle','nedle','neelde','nedlee','needl','beta fixture','bta','😀','CAFÉ','not-found','betx','beat','abcde','配置','ß','word test']) {
 for (const fields of [['Beta','Project Fixture'],['needle','latest conversation'],['😀 café 配置'],['configuration','beta_fixture','alphabet'],['word\t test']]) {
  for (const typoTolerant of [false,true]) search.push({query,fields,typoTolerant,matched:scoreTextFields(query,fields,{typoTolerant})!==null});
 }
}
const output=JSON.stringify({reference:'@getpaseo/server,protocol@0.21.0',projects,workspaces,agents,archives,search},null,2)+'\n';
const file=new URL('../tests/fixtures/rp-3h-v021/directory-oracle.json',import.meta.url);
if(process.argv[2]==='--write') await writeFile(file,output);else {assert.equal(process.argv[2],'--check');assert.equal(await readFile(file,'utf8'),output);}
console.log(JSON.stringify({ok:true,archive_cases:archives.length,search_cases:search.length,network:false,production_access:false}));
