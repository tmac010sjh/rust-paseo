#!/usr/bin/env node
// Real v0.21 resolver; only synthetic credentials, no network or persistent state.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {readFile,writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const require=createRequire(`${upstream}/server/package.json`);
const bcrypt=require('bcryptjs');
const {resolveSessionAdmission}=await import(pathToFileURL(`${upstream}/server/dist/server/server/session-admission-auth.js`));
const token='A'.repeat(43),password='synthetic-admission-latest';
const hash=await bcrypt.hash(password,4);
const credentials=[['none',undefined],['local_valid',{kind:'localCredential',token}],['local_invalid',{kind:'localCredential',token:'invalid'}],['password_valid',{kind:'password',password}],['password_invalid',{kind:'password',password:'invalid'}]];
const rows=[];
for(const configured of [false,true])for(const local of [false,true])for(const [credential,input] of credentials){
 const result=await resolveSessionAdmission({credential:input,passwordHash:configured?hash:undefined,localCredential:token,allowLocalCredential:local});
 rows.push({configured,local,credential,result:result.rejection?{rejection:result.rejection}:{auth_method:result.admission.authMethod}});
}
const evidence={oracle:'v0.21.0/session-admission-auth',credentials_in_evidence:false,rows};
const file=new URL('../tests/fixtures/rp-3h-v021/admission-oracle.json',import.meta.url);
if(process.argv.includes('--write'))await writeFile(file,JSON.stringify(evidence,null,2)+'\n');
else {assert(process.argv.includes('--check'));assert.deepEqual(evidence,JSON.parse(await readFile(file,'utf8')));}
console.log(JSON.stringify({oracle:evidence.oracle,cases:rows.length,passed:true,credentials_in_evidence:false}));
