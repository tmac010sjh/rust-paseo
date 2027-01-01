// Use the installed server's real resolver and provider registry in an isolated home.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';

export async function startReference(base, home) {
  const root = process.cwd();
  const load = file => import(pathToFileURL(join(base,file)));
  assert.equal(process.env.PATH,join(root,'empty'));
  assert.equal(home,join(root,'.paseo'));
  const {createPaseoDaemon} = await load('server/dist/server/server/bootstrap.js');
  const {BuiltinPluginLoader} = await load('server/dist/server/server/plugins/builtin/index.js');
  const {loadConfig} = await load('server/dist/server/server/config.js');
  const pino = createRequire(join(base,'server/package.json'))('pino');
  const config = loadConfig(home, {env:{}, relayEnabledFallback:false});
  assert.equal(config.paseoHome, home);
  assert.equal(config.relayEnabled, false);
  assert.deepEqual(config.agentClients, {});
  // Use the actual persisted MCP/tool settings and the built-in provider registry.
  // The test factory supplies three always-available providers and drops settings.
  const daemon = await createPaseoDaemon({...config, listen:'127.0.0.1:0', hostnames:[],
    pluginsEnabled:false, staticDir:join(root,'static'), speech:undefined, voiceLlmProvider:null},
    pino({level:'silent'}), {lazyTerminalWorker:true, builtinPlugins:new BuiltinPluginLoader(undefined, []),
      // Both listener implementations read the network synchronously during get_status.
      getTailscaleNetwork: () => ({addresses:[], otherAddresses:new Set()})});
  try {
    await daemon.start();
    const target = daemon.getListenTarget();
    assert.equal(target.type,'tcp');
    return {port:target.port, close: async () => { await daemon.stop(); await daemon.agentManager.flush(); }};
  } catch (e) {
    await daemon.stop();
    throw e;
  }
}
