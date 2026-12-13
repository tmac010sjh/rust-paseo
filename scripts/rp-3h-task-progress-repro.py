#!/usr/bin/env python3
"""Complete three-frame public progress repro; PRD §63. Build providers in the task target first."""
import hashlib, json, os, pathlib, subprocess, sys, tempfile
root = pathlib.Path(__file__).resolve().parent.parent
target = pathlib.Path(os.environ.get('CARGO_TARGET_DIR') or '/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat')
assert target == pathlib.Path('/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat'), 'Use the authorized task target'
revision = subprocess.check_output(['git','rev-parse',sys.argv[1] if len(sys.argv)>1 else 'HEAD'], cwd=root, text=True).strip()
source = subprocess.check_output(['git','show',revision+':crates/paseo-providers/src/claude_children.rs'], cwd=root)
base = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent/providers/claude/subagents'
frames = [{'type':'system','subtype':'task_started','task_id':'t','tool_use_id':'child','task_type':'local_agent','subagent_type':'Explore'}, {'type':'system','subtype':'task_progress','task_id':'t','usage':{'total_tokens':1000}}, {'type':'system','subtype':'task_progress','task_id':'t','usage':{'total_tokens':1000}}]
js = 'const {ClaudeTaskProtocolSource}=await import('+json.dumps(base+'/live-source.js')+'); const {foldSubagentObservations}=await import('+json.dumps(base+'/observation.js')+'); const s=new ClaudeTaskProtocolSource(); for(const f of '+json.dumps(frames)+') console.log(JSON.stringify(foldSubagentObservations(s.observe(f))));'
expected = [json.loads(s) for s in subprocess.check_output(['node','--input-type=module','-e',js], text=True).splitlines()]
lib = max([*target.glob('debug/deps/libserde_json-*.rlib'), *target.glob('debug/build/serde_json/*/out/libserde_json-*.rlib')], key=lambda p:p.stat().st_mtime)
with tempfile.TemporaryDirectory(prefix='progress-repro-', dir=root/'target') as tmp:
    folder = pathlib.Path(tmp); module = folder/'claude_children.rs'; module.write_bytes(source)
    rust = 'mod contract { #[derive(Debug)] pub enum ProviderError { Protocol(String) } pub type Result<T> = std::result::Result<T, ProviderError>; } #[path='+json.dumps(str(module))+'] mod claude_children; fn main() { let mut t=claude_children::Tasks::default(); for f in serde_json::from_str::<Vec<serde_json::Value>>(r#"'+json.dumps(frames)+'"#).unwrap() { println!("{}",serde_json::to_string(&t.observe(&f,65536).unwrap()).unwrap()); } }'
    src = folder/'probe.rs'; src.write_text(rust); exe = folder/'probe'
    cmd = ['rustc','--edition=2024','-Awarnings',str(src),'--extern','serde_json='+str(lib),'-o',str(exe)]
    for dependency in [target/'debug/deps', *target.glob('debug/build/*/*/out')]: cmd += ['-L','dependency='+str(dependency)]
    for name in ['ryu_js', 'serde']:
        dependency = max([*target.glob('debug/deps/lib'+name+'-*.rlib'), *target.glob('debug/build/'+name.replace('_','-')+'/*/out/lib'+name+'-*.rlib')], key=lambda p:p.stat().st_mtime); cmd += ['--extern',name+'='+str(dependency)]
    subprocess.run(cmd, check=True)
    actual = [json.loads(s) for s in subprocess.check_output([str(exe)], text=True).splitlines()]
    report = dict(passed=actual==expected, revision=revision, worktree=str(root), target=str(target), source_sha256=hashlib.sha256(source).hexdigest(), probe_sha256=hashlib.sha256(exe.read_bytes()).hexdigest(), verifier_sha256=hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest(), frames=3, actual=actual, expected=expected, network=False, external_models=False, production_access=False)
    print(json.dumps(report, ensure_ascii=False), flush=True)
    assert actual == expected, 'claude_task_progress_subtitle_missing'
