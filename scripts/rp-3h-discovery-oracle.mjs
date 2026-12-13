#!/usr/bin/env node
// Freeze released discovery primitives using synthetic memory data only.
import assert from 'node:assert/strict';
import {readFile,writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const root='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const load=file=>import(pathToFileURL(`${root}/server/dist/server/server/${file}.js`));
assert.equal(JSON.parse(await readFile(`${root}/server/package.json`,'utf8')).version,'0.21.0');
const {textFieldsMatchClass}=await import(pathToFileURL(`${root}/protocol/dist/search/text-match.js`));
const {extractMetadataSearchFields,matchesWorkspaceFilterFields,WorkspaceDirectory}=await load('workspace-directory');
const {AgentDirectory,createFetchAgentsPager,agentQueryMatchClass}=await load('agent/directory');
const classifications=[];
for(const query of ['', 'needle','nede','beta','bta','beta fixture','café','😀','配置','strasse','İ','a.b','a b','ab','ABC']) {
 for(const fields of [['needle','latest conversation'],['beta','fixture'],['alphabet','arbitrary'],['a.b','a b','ab'],['😀 配置 café','STRASSE','İSTANBUL'],['someBetaThing','b e t a'],['new-beta-release','NEEDLEWORK']]) {
  classifications.push({query,fields,output:textFieldsMatchClass(query,fields)});
 }
}
const metadatas=[null,{}, {ignoredKey:'value',empty:' ',nil:null,number:12,bool:false}, {nested:{a:{value:'depth2',deep:{value:'hidden'}}},array:['a',{b:'b'},['c',['hidden']]]}, {last:'last',issues:[{title:'issue title',number:23},{labels:['too deep']}],first:'first'}, {values:Array.from({length:70},(_,i)=>String(i))}];
const metadata=metadatas.map(input=>({input,output:extractMetadataSearchFields(input)}));
const fields=['Alpha','Renamed workspace','feature/search','Fixture project','p-1','/tmp/fixture/one','workspace-full-id','urgent','metadata-value'];
const filters=[{}, {query:'fixture Alpha'},{query:'feature/search'},{query:'urgent'},{query:'metadata-value'},{query:'p-1'},{query:'workspace-full-id'},{query:'nothing else matches'}, {query:'apl'},{idPrefix:'does-not-match'}, {projectId:' p-1 '},{projectId:'  '},{projectId:'p-2'}, {cwd:' /tmp/fixture '},{cwd:'/tmp/fix'},{cwd:'/tmp/fixture/one/../one/'},{cwd:'/tmp/fixture/other/..'},{cwd:'  '},{includeBackground:true},{query:'workspace-full'},{query:' workspace-full-id '}];
const workspaceFilters=[];
for(const background of [false,true]) for(const filter of filters) {
 const input={id:'workspace-full-id',projectId:'p-1',cwd:'/tmp/fixture/one',background,fields,filter};
 workspaceFilters.push({input,output:matchesWorkspaceFilterFields({...input,searchFields:()=>fields})});
}
const at=day=>`2026-01-${String(day).padStart(2,'0')}T00:00:00.000Z`;
const agent=(id,title,status,day,extra={})=>({id,title,status,provider:'claude',model:'configured',cwd:'/tmp/fixture/one',workspaceId:'workspace-full-id',createdAt:at(1),updatedAt:at(day),labels:{},...extra});
const agents=[agent('a','Beta task','idle',3),agent('b','alphabet','running',9),agent('c','B xx T xx A','closed',15),agent('d','beta task','error',4,{requiresAttention:true,attentionTimestamp:at(19)}),agent('e','Beta archived','closed',7,{archivedAt:at(20)}),agent('f','Background task','idle',21,{background:true}),agent('g','Child','idle',13,{labels:{'paseo.parent-agent-id':'a'}}),agent('h','Runtime model','idle',5,{runtimeInfo:{provider:'claude',sessionId:'offline-session',model:'native-model',thinkingOptionId:'high'}}),agent('i','elsewhere','closed',12,{cwd:'/tmp/fixture/other',workspaceId:'other-workspace'}),agent('j','Internal','idle',25,{internal:true})];
const projects={'workspace-full-id':{projectKey:'project-key',projectName:'Fixture project',workspaceName:'Alpha',checkout:{currentBranch:'feature/search'}},'other-workspace':{projectKey:'other-key',projectName:'Other',workspaceName:'Other',checkout:{currentBranch:'main'}}};
const directory=new AgentDirectory({manager:{listAgents:()=>[]},storage:{listActive:async()=>agents,listByWorkspaces:async ids=>agents.filter(agent=>ids.has(agent.workspaceId))},workspaces:{get:async id=>({workspaceId:id,background:false})},isStoredProviderAvailable:()=>true,isProviderVisible:()=>true,projectStored:record=>record,resolveProjectPlacement:async id=>projects[id]??null});
const queries=[{}, {order:'attention'}, {query:'beta',limit:1},{query:'bta'},{query:'  beta  ',order:'attention'},{query:'claude/native-model'},{query:'configured'},{query:'feature/search'}, {workspaceId:' workspace-full-id '},{cwd:'/tmp/fixture/one/../one/'},{cwd:'/tmp/fix'},{includeArchived:true,archivedOnly:true},{excludeSubagents:true},{includeBackground:true},{statuses:['idle']},{requiresAttention:true},{thinkingOptionId:'high'},{thinkingOptionId:null},{labels:{'paseo.parent-agent-id':'a'}},{projectKeys:['other-key']},{projectKeys:['not-a-key']},{query:'nothing-matches'},{query:'fixture',limit:2},{order:'attention',limit:2}];
const queryCases=[];
const summarize=page=>({ids:page.entries.map(entry=>entry.agent?.id??entry.id),totalCount:page.totalCount??page.pageInfo?.totalCount,hasMore:page.hasMore??page.pageInfo?.hasMore,nextCursor:page.nextCursor??page.pageInfo?.nextCursor??null});
const agentSortCases=[];
const pager=createFetchAgentsPager();
for(const input of [{}, {query:'beta'},{query:'bta'},{includeArchived:true},{requiresAttention:true},{thinkingOptionId:null}]) {
 for(const sort of [[{key:'title',direction:'asc'}],[{key:'status_priority',direction:'asc'},{key:'updated_at',direction:'desc'}],[{key:'archived_at',direction:'desc'}],[{key:'created_at',direction:'asc'},{key:'created_at',direction:'desc'}]]) {
  const normalized=pager.normalizeSort(sort);
  const candidates=(await directory.loadQueryCandidates(input,filter=>directory.list(filter))).filter(a=>!input.query||agentQueryMatchClass(input.query,a,projects[a.workspaceId])).sort((a,b)=>pager.compare(a,b,normalized));
  const pages=[];let cursor;
  do { const after=cursor?candidates.filter(a=>pager.compareWithCursor(a,pager.decode(cursor,normalized),normalized)>0):candidates;const selected=after.slice(0,2);const hasMore=selected.length<after.length;cursor=hasMore?pager.encode(selected.at(-1),normalized):null;pages.push({ids:selected.map(a=>a.id),totalCount:candidates.length,hasMore,nextCursor:cursor}); }while(cursor);
  agentSortCases.push({input,sort,pages});
 }
}
const workspace=(id,name,day,extra={})=>({workspaceId:id,projectId:'p-1',cwd:`/tmp/fixture/${id}`,kind:'directory',displayName:name,title:null,branch:'feature/search',createdAt:at(1),updatedAt:at(day),archivedAt:null,background:false,...extra});
const workspaces=[workspace('w-a','Beta task',3),workspace('w-b','alphabet',9),workspace('w-c','BxxTxxA',15),workspace('w-d','beta task',4,{metadata:{issues:[{title:'issue-needle'}]}}),workspace('w-e','Archived',20,{archivedAt:at(20)}),workspace('w-f','Background',21,{background:true}),workspace('w-g','other workspace',11,{projectId:'p-archived'}),workspace('w-h','Beta',3,{labels:['urgent']})];
const workspaceProjects=[{projectId:'p-1',displayName:'Fixture project',rootPath:'/tmp/fixture',archivedAt:null},{projectId:'p-archived',displayName:'Archived project',rootPath:'/tmp/archived',archivedAt:at(20)}];
const promptTimes={'w-a':at(18),'w-d':at(19)};
const workspaceDirectory=new WorkspaceDirectory({workspaceRegistry:{listActive:async()=>workspaces.filter(w=>!w.archivedAt)},projectRegistry:{list:async()=>workspaceProjects},workspaceLastUserMessageTimes:async()=>new Map(Object.entries(promptTimes)),resolveWorkspaceName:w=>w.title??w.displayName,logger:{debug(){}}});
// Only render descriptors in memory; selection, filtering, ranking and cursors stay upstream.
workspaceDirectory.buildDescriptorsForRecords=async ({activeRecords})=>new Map(activeRecords.map(w=>[w.workspaceId,{id:w.workspaceId,name:w.title??w.displayName,projectId:w.projectId}]));
workspaceDirectory.resolveFetchEmptyProjects=()=>[];
workspaceDirectory.resolveCandidateStatusBuckets=async()=>new Map([['w-b','running'],['w-d','attention']]);
const workspaceCases=[];
for(const filter of [{},{query:'beta'},{query:'bta'},{query:'urgent'},{query:'issue-needle'},{query:'w-f'},{includeBackground:true},{projectId:' p-1 '},{idPrefix:'ignored'},{cwd:'/tmp/fixture/w-a'}]) {
 for(const sort of [undefined,[{key:'name',direction:'asc'}],[{key:'status_priority',direction:'asc'},{key:'activity_at',direction:'desc'}],[{key:'project_id',direction:'desc'}]]) {
  let cursor;const pages=[];
  do {const result=await workspaceDirectory.listFetchEntries({filter,sort,page:{limit:2,...(cursor?{cursor}:{})}});pages.push(summarize(result));cursor=result.pageInfo.nextCursor;assert(pages.length<20);}while(cursor);
  workspaceCases.push({filter,...(sort?{sort}:{}),pages});
 }
}
for(const input of queries) {
 let cursor;const pages=[];
 do {
  const page=await directory.queryAgents({...input,limit:input.limit??3,...(cursor?{cursor}:{})});
  pages.push({ids:page.entries.map(entry=>entry.agent.id),totalCount:page.totalCount,hasMore:page.hasMore,nextCursor:page.nextCursor});cursor=page.nextCursor;
  assert(pages.length<20);
 }while(cursor);
 queryCases.push({input,pages});
}
const cursorErrors=[];
for(const [input,cursor] of [[{},'invalid'],[{order:'attention'},'invalid'],[{query:'changed'},queryCases.find(c=>c.input.query==='beta').pages[0].nextCursor]]) {
 try {await directory.queryAgents({...input,cursor});assert.fail('bad cursor accepted');}
 catch(error){assert.equal(error.name,'CursorError');cursorErrors.push({input,cursor,error:error.message});}
}
const output=JSON.stringify({reference:'@getpaseo/server,protocol@0.21.0',classifications,metadata,workspaceFilters,agents,projects,queryCases,agentSortCases,workspaces,workspaceProjects,promptTimes,workspaceCases,cursorErrors},null,2)+'\n';
const file=new URL('../tests/fixtures/rp-3h-v021/discovery-oracle.json',import.meta.url);
if(process.argv[2]==='--write')await writeFile(file,output);else {assert.equal(process.argv[2],'--check');assert.equal(await readFile(file,'utf8'),output);}
console.log(JSON.stringify({passed:true,classifications:classifications.length,metadata:metadata.length,workspace_filters:workspaceFilters.length,agent_queries:queryCases.length,agent_sort_cases:agentSortCases.length,workspace_pages:workspaceCases.reduce((n,c)=>n+c.pages.length,0),pages:queryCases.reduce((n,c)=>n+c.pages.length,0),cursor_errors:cursorErrors.length,network:false,production_access:false}));
