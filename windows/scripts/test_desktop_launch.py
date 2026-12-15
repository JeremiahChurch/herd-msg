"""Reproduce Desktop startup with its resolved command, OS environment and cwd.

The old installed receiver is launched unchanged once. The replacement is
extracted to a disposable Windows folder. Its status-only check uses the same
mailbox arguments, without sending mail or changing links or installed files.
Legacy compatibility and fresh startup use disposable mailboxes.
"""
import ast
import base64
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import threading
import time
import zipfile

from interop_support import ROOT, EVIDENCE, HOME, WIN, PS, await_condition, winpath

HELPER = '/home/jchurch/compliance/bin/claude-devcontainer'
CONTAINER = '/tmp/herd-desktop-contract'
APP = Path('/mnt/c/Users/jerem/AppData/Roaming/Claude')
NAME = 'local.mcpb.local-build-for-jc.herd-windows-receiver'
INSTALLED = APP / 'Claude Extensions' / NAME
LOG = Path('/mnt/c/Users/jerem/AppData/Local/Claude/Logs/mcp-server-Herd Windows Receiver.log')
LIVE_HOME = '/home/jchurch/herd-windows-receiver/state/windows'
OUTPUT = EVIDENCE / 'desktop-startup'
OUTPUT.mkdir(exist_ok=True)
launcher = WIN / 'desktop-launch.ps1'
shutil.copy2(ROOT / 'scripts/desktop-launch.ps1', launcher)
ps = [PS, '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-File', winpath(launcher)]
profile = json.loads(subprocess.check_output([*ps, '-Snapshot'], text=True, timeout=20))
# Desktop replaces PATH with its runtime search list, shown in this server's log.
lines = LOG.read_text().splitlines()
start = max(i for i, line in enumerate(lines) if 'paths: [' in line)
paths = []
for line in lines[start + 1:]:
    if '[length]' in line:
        break
    paths.append(ast.literal_eval(line.strip().removesuffix(',')))
assert len(paths) == 31
env = {key.upper(): value for key, value in profile['env'].items()}
env['PATH'] = ';'.join(paths)
profile['env'] = env
(OUTPUT / 'launch-profile.json').write_text(json.dumps(profile, indent=2) + '\n')

folder = WIN / 'replacement extension'
folder.mkdir()
with zipfile.ZipFile(ROOT / 'dist/herd-windows-desktop-0.2.2.mcpb') as archive:
    for name in ['herd-windows-receiver.exe', 'herd-windows-bridge']:
        (folder / name).write_bytes(archive.read(name))
    new_manifest = json.loads(archive.read('manifest.json'))
installed_manifest = json.loads((INSTALLED / 'manifest.json').read_text())
assert installed_manifest['version'] == '0.2.1'
fixture = {'old': installed_manifest, 'new': new_manifest, 'oldPath': winpath(INSTALLED),
           'newPath': winpath(folder), 'liveHome': LIVE_HOME, 'testHome': str(HOME)}
loader = """
import fs from 'node:fs';
import {getMcpConfigForManifest} from '@anthropic-ai/mcpb';
const f=JSON.parse(fs.readFileSync(process.argv[2]));
const resolve=(manifest,path,userConfig={})=>getMcpConfigForManifest({manifest,extensionPath:path,userConfig,systemDirs:{},pathSeparator:'\\\\'});
console.log(JSON.stringify({installed:await resolve(f.old,f.oldPath),live:await resolve(f.new,f.newPath),
 legacy:await resolve(f.new,f.newPath,{home:f.testHome+'/legacy',session:'desktop-launch-contract'}),
 cold:await resolve(f.new,f.newPath,{home:f.testHome+'/cold',session:'desktop-launch-cold'})}));
"""
files = {'launch-fixture.json': json.dumps(fixture).encode(), 'launch-loader.mjs': loader.encode(),
         'desktop-sdk-contract.mjs': (ROOT / 'scripts/desktop-sdk-contract.mjs').read_bytes()}
payload = base64.b64encode(json.dumps({name: base64.b64encode(raw).decode() for name, raw in files.items()}).encode()).decode()
prepare = 'import base64,json;from pathlib import Path;files=json.loads(base64.b64decode(' + repr(payload) + '));root=Path(' + repr(CONTAINER) + ');[(root/name).write_bytes(base64.b64decode(raw)) for name,raw in files.items()]'
command = 'python3 -c ' + shlex.quote(prepare) + ' && node ' + CONTAINER + '/launch-loader.mjs ' + CONTAINER + '/launch-fixture.json'
resolved = json.loads(subprocess.check_output([HELPER, 'exec', '--default', command], cwd='/home/jchurch/compliance', text=True, timeout=40))

def native(label, config):
    launch = {**config, 'cwd': profile['cwd'], 'env': env}
    target = WIN / (label + '.json')
    target.write_text(json.dumps(launch))
    return subprocess.Popen([*ps, '-Config', winpath(target)], stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

def relay(source, target):
    try:
        for line in source:
            target.write(line); target.flush()
    except (OSError, ValueError):
        pass
    finally:
        try: target.close()
        except OSError: pass

def sdk_check(label, config, status_only=False):
    receiver = native(label, config)
    command = 'node ' + CONTAINER + '/desktop-sdk-contract.mjs' + (' --status-only' if status_only else '')
    sdk = subprocess.Popen([HELPER, 'exec', '--default', command], cwd='/home/jchurch/compliance',
                           stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    threads = [threading.Thread(target=relay, args=(sdk.stdout, receiver.stdin), daemon=True),
               threading.Thread(target=relay, args=(receiver.stdout, sdk.stdin), daemon=True)]
    for thread in threads: thread.start()
    try:
        code = sdk.wait(timeout=80)
        errors = sdk.stderr.read()
        records = [line.removeprefix('CONTRACT_RESULT ') for line in errors.splitlines() if line.startswith('CONTRACT_RESULT ')]
        assert code == 0 and len(records) == 1, errors
        result = json.loads(records[0])
        assert result['passed'] and result['server']['version'] == '0.2.2'
        receiver.wait(timeout=30)
        assert receiver.returncode == 0, receiver.stderr.read()
        return result
    finally:
        for child in [sdk, receiver]:
            if child.poll() is None: child.terminate(); child.wait(timeout=10)
        for thread in threads: thread.join(timeout=3)

# Preserve the exact already-running legacy executable without restarting it.
old_binary = OUTPUT / 'legacy-bridge'
matches = []
for proc in Path('/proc').iterdir():
    if proc.name.isdigit():
        try:
            args = (proc / 'cmdline').read_bytes().split(b'\0')
            if b'broker' in args and LIVE_HOME.encode() in args: matches.append(proc / 'exe')
        except OSError: pass
assert len(matches) == 1
shutil.copyfile(matches[0], old_binary)
old_binary.chmod(0o700)
legacy_home = HOME / 'legacy'
broker = subprocess.Popen([str(old_binary), 'broker', '--home', str(legacy_home)],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
try:
    await_condition(lambda: (legacy_home / 'windows.sock').exists())
    # Exact installed executable and resolved arguments, with Desktop's cwd/env.
    old = native('installed-failure', resolved['installed'])
    output, errors = old.communicate('{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}\n', timeout=35)
    assert old.returncode == 1 and not output and 'dedicated bridge startup failed' in errors, (old.returncode, output, errors)
    # A disposable copy of the same legacy broker reproduces the same failure.
    old_config = dict(resolved['legacy'])
    old_config['command'] = resolved['installed']['command']
    old_config['args'] = [arg.replace(winpath(folder), winpath(INSTALLED)) for arg in old_config['args']]
    old = native('isolated-failure', old_config)
    output, errors = old.communicate('', timeout=35)
    assert old.returncode == 1 and 'dedicated bridge startup failed' in errors
    legacy = sdk_check('legacy-fixed', resolved['legacy'])
    cold = sdk_check('cold-fixed', resolved['cold'])
    live = sdk_check('same-mailbox-status', resolved['live'], status_only=True)
    assert live['address'] == 'windows-desktop-jc@windows-receiver'
    result = {'passed': True, 'cwd': profile['cwd'], 'environment_source': 'Desktop OS-variable allowlist plus logged MCP PATH',
              'installed_0_2_1_exact_launch_reproduced': True, 'isolated_legacy_failure_reproduced': True,
              'legacy_bridge_sha256': hashlib.sha256(old_binary.read_bytes()).hexdigest(),
              'replacement_with_same_legacy_bridge': legacy, 'replacement_cold_start': cold,
              'replacement_same_mailbox_status': live, 'installed_extension_modified': False,
              'running_legacy_broker_restarted': False, 'live_messages_sent': False}
    (OUTPUT / 'launch-result.json').write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result, indent=2))
finally:
    broker.terminate(); broker.wait(timeout=10)
    def owned_brokers():
        found = []
        for proc in Path('/proc').iterdir():
            if proc.name.isdigit():
                try:
                    if (proc / 'exe').resolve() == folder / 'herd-windows-bridge': found.append(int(proc.name))
                except (OSError, RuntimeError): pass
        return found
    deadline = time.monotonic() + 42
    while owned_brokers() and time.monotonic() < deadline:
        time.sleep(.2)
    for procid in owned_brokers():
        os.kill(procid, 15)
