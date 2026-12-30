// Only the isolated manager's initial, disabled registrations are fixtures.
// Exercise all mutations through the published CLI and SDK endpoints.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {mkdir,readFile,writeFile} from 'node:fs/promises';
import path from 'node:path';
import {connectClient} from '../../../tests/node_compat/oracle.mjs';

async function referenceOwnership(manager,ref,foreign,report) {
  const id = foreign.registrationId;
  assert.equal(manager.info.version,ref.versions.cli);
  assert(manager.info.permissions.includes('access.manage'));
  const restricted = await connectClient(ref,manager.daemon.endpoint,{...manager.daemon.clientOptions,
    clientId:randomUUID(),sessionPermissions:['daemon.read','tunnel.manage']});
  try {
    const {permissions} = restricted.getLastServerInfoMessage();
    assert(permissions.includes('tunnel.manage') && !permissions.includes('access.manage'));
    const denied = err=>err.code==='permission_denied';
    await assert.rejects(restricted.updateHost(id,{metadata:{},label:'mixed'}),denied);
    await assert.rejects(restricted.updateHost(id,{connection:foreign.connection}),denied);
    await assert.rejects(restricted.removeHost(id),denied);
    assert.equal((await restricted.listHosts()).hosts[0].label,foreign.label);
    const renamed = await restricted.updateHost(id,{label:'renamed',enabled:false});
    assert.deepEqual(renamed.source,foreign.source);
    assert.equal(renamed.label,'renamed');
    await manager.client.removeHost(id);
    assert.deepEqual((await restricted.listHosts()).hosts,[]);
    report.push({operation:'reference-ownership',manager:manager.info.serverId,version:manager.info.version,
      registrationId:id,sourceId:foreign.source.id,restrictedDenials:3,accessManagerRemoved:true});
  } finally { await restricted.close(); }
}

export async function registrationOwnership({instance,cli,rpc,report,old,latest}) {
  const target = await instance('restart');
  try {
    const connection = target.daemon.endpoint;
    const key = randomUUID();
    const row = (id,key) => ({registrationId:'hst_'+randomUUID(),source:{id,key},
      serverId:null,enabled:false,status:'disabled',connection,targetDescription:'tcp://'+connection,
      label:'original',metadata:{env:'offline'},lastOnlineAt:null,nextRetryAt:null,error:null});
    const foreign = row('other',key), local = row('local',randomUUID());
    const id = foreign.registrationId;
    const seed = rows => async home=>{
      await mkdir(home,{recursive:true,mode:0o700});
      await writeFile(path.join(home,'hosts.json'),JSON.stringify(rows),{mode:0o600,flag:'wx'});
    };
    for (const [kind,ref] of [['old',old],['latest',latest]]) {
      const node = await instance(kind,undefined,seed([foreign]));
      try { await referenceOwnership(node,ref,foreign,report); }
      finally { await node.close(); }
    }
    const manager = await instance('manager',undefined,seed([foreign,local]));
    try {
      assert(!manager.info.permissions.includes('access.manage'));
      const persisted = async () => JSON.parse(await readFile(path.join(manager.sandbox.env.PASEO_HOME,'hosts.json'),'utf8'));
      const list = async () => (await manager.client.listHosts()).hosts;
      const original = await list();
      assert.deepEqual(original[0].source,foreign.source);
      assert.deepEqual(original[1].source,{id:'owner',key:local.source.key});
      const meta = await cli(manager,null,['host','update',id,'--label','mixed','--meta','env=changed']);
      const [onDisk] = await persisted();
      report.push({operation:'foreign-metadata-update',manager:manager.info.serverId,registrationId:id,
        sourceId:foreign.source.id,labelChanged:onDisk.label!==foreign.label,
        metadataChanged:onDisk.metadata.env!==foreign.metadata.env,code:meta.code});
      assert.equal(meta.code,'permission_denied');
      for (const [name,patch] of [['connection',{connection}],['replace',{connection,replaceIdentity:true}],
        ['metadata',{metadata:{}}]]) {
        await assert.rejects(rpc(manager,'foreign-'+name,{type:'hosts.update.request',registrationId:id,patch}),
          err=>err.code==='permission_denied');
      }
      assert.equal((await cli(manager,null,['host','rm',id])).code,'permission_denied');
      assert.deepEqual(await list(),original);
      assert.deepEqual(await persisted(),[foreign,local]);
      const renamed = await cli(manager,null,['host','update',id,'--label','renamed']);
      assert.equal(renamed.code,'ok');
      assert.deepEqual(renamed.data.source,foreign.source);
      assert.equal((await cli(manager,null,['host','disable',id])).code,'ok');
      const changed = await manager.client.updateHost(local.registrationId,{metadata:{migrated:'true'}});
      assert.equal(changed.source.id,'owner');
      const own = await manager.client.addHost({connection,sourceKey:key});
      assert.notEqual(own.registrationId,id);
      assert.deepEqual(own.source,{id:'owner',key});
      const replay = await manager.client.addHost({connection,sourceKey:key});
      assert.equal(replay.registrationId,own.registrationId);
      await manager.client.removeHost(own.registrationId);
      const managerId = manager.info.serverId;
      await manager.restart();
      assert.equal(manager.info.serverId,managerId);
      const restored = await list();
      assert.deepEqual(restored,[{...original[0],label:'renamed'},changed]);
      await assert.rejects(manager.client.removeHost(id),err=>err.code==='permission_denied');
      await manager.client.removeHost(local.registrationId);
      assert.deepEqual(await persisted(),[{...foreign,label:'renamed'}]);
      report.push({operation:'registration-ownership',manager:managerId,registrationId:id,
        sourceId:foreign.source.id,localMigrated:true,independentKeys:true,foreignWrites:0,code:'ok'});
    } finally { await manager.close(); }
  } finally { await target.close(); }
}
