#!/usr/bin/env node
// Read-only real v0.21.0 helper oracle. All passwords/hashes are synthetic and
// confined to process memory; the frozen output contains only public outcomes.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {pathToFileURL} from 'node:url';
import {readFile,writeFile} from 'node:fs/promises';
import path from 'node:path';
const root='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server';
const require=createRequire(`${root}/package.json`);
const {default:bcrypt}=await import(pathToFileURL(require.resolve('bcryptjs')));
assert.equal(typeof bcrypt.hash,'function');
const {DaemonPasswordStore}=await import(pathToFileURL(`${root}/dist/server/server/auth/daemon-password-store.js`));
const {DAEMON_PASSWORD_BCRYPT_COST,DAEMON_PASSWORD_MAX_UTF8_BYTES}=await import(pathToFileURL(`${root}/dist/server/server/auth.js`));
const {version}=JSON.parse(await readFile(`${root}/package.json`,'utf8'));
assert.equal(version,'0.21.0');assert.equal(DAEMON_PASSWORD_BCRYPT_COST,12);assert.equal(DAEMON_PASSWORD_MAX_UTF8_BYTES,72);
const names={at_limit:'界'.repeat(24),over_limit:'界'.repeat(25),next:'synthetic-next',last:'synthetic-last',wrong:'synthetic-wrong',empty:''};
const rows=[];let persisted=0,fail=false;
const store=new DaemonPasswordStore({hashPassword:p=>bcrypt.hash(p,4),persistHash:async()=>{if(fail)throw new Error('synthetic persistence failure');persisted++;}});
const status=s=>({configured:s.getStatus().configured,managed_by_env:s.getStatus().managedByEnv,version:s.getVersion()});
async function set(id,password,current,local,subject=store){
 let result;
 try {const r=await subject.setPassword({password:password===null?null:names[password],currentPassword:names[current],isLocalCredential:local});result={password_configured:r.passwordConfigured,previous_configured:r.previousConfigured,changed:r.changed};}
 catch(e){assert(e.code||e.message==='synthetic persistence failure','unexpected password oracle helper failure');result={code:e.code??'handler_error',error:e.code?e.message:'Failed to persist daemon password'};}
 rows.push({id,result,status:status(subject),persisted});
}
async function verify(id,password){const r=await store.verify(names[password]);rows.push({id,result:r,status:status(store),persisted});}
await set('remove_unset',null,undefined,false);
await set('empty','empty',undefined,true);
await set('utf8_over_limit','over_limit',undefined,true);
await set('utf8_at_limit','at_limit',undefined,false);
await verify('verify_initial','at_limit');
await set('remote_missing','next',undefined,false);
await set('remote_empty_current','next','empty',false);
await set('remote_wrong','next','wrong',false);
await set('remote_change','next','at_limit',false);
await verify('verify_old','at_limit');
await verify('verify_new','next');
await set('local_replace','last',undefined,true);
await set('same_password','last',undefined,true);
await set('remote_remove_wrong',null,'wrong',false);
await set('remote_remove',null,'last',false);
await verify('verify_removed','wrong');
await set('remove_again',null,undefined,false);
fail=true;await set('persist_failure','next',undefined,true);fail=false;
await verify('verify_after_failed_persist','wrong');
await set('retry_after_failed_persist','next',undefined,true);
const managed=new DaemonPasswordStore({managedByEnv:true});
await set('managed_set','next',undefined,true,managed);
await set('managed_remove',null,undefined,true,managed);
await set('managed_invalid_precedence','empty',undefined,true,managed);
const version_races=[];
for(const [id,remove,matched] of [['replace_valid',false,true],['remove_valid',true,true],['remove_wrong',true,false]]) {
 let entered,release;const waiting=new Promise(resolve=>{entered=resolve;});const gate=new Promise(resolve=>{release=resolve;});
 const subject=new DaemonPasswordStore({hashPassword:p=>bcrypt.hash(p,4),comparePassword:async()=>{entered();await gate;return matched;}});
 await subject.setPassword({password:names.next,isLocalCredential:true});
 const verifying=subject.verify(names.next);await waiting;
 await subject.setPassword({password:remove?null:names.last,isLocalCredential:true});release();
 version_races.push({id,result:await verifying,status:status(subject)});
}
const out={schema_version:1,upstream_version:version,bcrypt_test_cost:4,production_bcrypt_cost:DAEMON_PASSWORD_BCRYPT_COST,rows,version_races,network:false,external_models:false,credentials_in_evidence:false};
const dest=path.resolve('tests/fixtures/rp-3h-v021/password-oracle.json');
if(process.argv.includes('--write'))await writeFile(dest,JSON.stringify(out,null,2)+'\n');
else assert.deepEqual(JSON.parse(await readFile(dest,'utf8')),out);
console.log(JSON.stringify({oracle:'daemon-password-store',cases:rows.length,version_races:version_races.length,passed:true,credentials_in_evidence:false}));
