"""Run Anthropic's loader and the official MCP SDK against native Windows fixtures.

Run Node only through the project's devcontainer helper. The npm dependencies
must be installed in /tmp/herd-desktop-contract inside that container.
"""
import base64
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import threading
import time
import zipfile

from interop_support import ROOT, EVIDENCE, HOME, WIN, MCP, winpath

HELPER = '/home/jchurch/compliance/bin/claude-devcontainer'
CONTAINER = '/tmp/herd-desktop-contract'
old_dir, new_dir = WIN / 'old extension', WIN / 'new extension'
manifest = {}
for label, version, folder in [('old', '0.2.0', old_dir), ('new', '0.3.1', new_dir)]:
    folder.mkdir()
    with zipfile.ZipFile(ROOT / f'dist/herd-windows-desktop-{version}.mcpb') as archive:
        manifest[label] = json.loads(archive.read('manifest.json'))
        for name in ['herd-windows-receiver.exe', 'herd-windows-bridge' if label == 'old' else f'herd-windows-bridge-{version}']:
            (folder / name).write_bytes(archive.read(name))
fixture = {'oldManifest': manifest['old'], 'newManifest': manifest['new'],
           'oldPath': winpath(old_dir), 'newPath': winpath(new_dir), 'home': str(HOME)}
files = {'fixture.json': json.dumps(fixture).encode()}
for name in ['desktop-loader-contract.mjs', 'desktop-sdk-contract.mjs']:
    files[name] = (ROOT / 'scripts' / name).read_bytes()
payload = base64.b64encode(json.dumps({name: base64.b64encode(raw).decode() for name, raw in files.items()}).encode()).decode()
prepare = 'import base64,json;from pathlib import Path;files=json.loads(base64.b64decode(' + repr(payload) + '));root=Path(' + repr(CONTAINER) + ');[(root/name).write_bytes(base64.b64decode(raw)) for name,raw in files.items()]'
command = 'python3 -c ' + shlex.quote(prepare) + ' && node ' + CONTAINER + '/desktop-loader-contract.mjs ' + CONTAINER + '/fixture.json'
resolved = subprocess.run([HELPER, 'exec', '--default', command], cwd='/home/jchurch/compliance', capture_output=True, text=True, timeout=40)
if resolved.returncode:
    raise RuntimeError(resolved.stderr)
configuration = json.loads(resolved.stdout)
assert configuration['oldMissing'] and configuration['oldSkipped'] and not configuration['newMissing']

def relay(source, destination):
    try:
        for line in source:
            destination.write(line)
            destination.flush()
    except (OSError, ValueError):
        pass
    finally:
        try:
            destination.close()
        except OSError:
            pass

def run_sdk(config, expected):
    # No synthetic initialize occurs first: the official SDK owns this connection.
    native = MCP('powershell', [], resolved=config, protocol_client=False)
    sdk = subprocess.Popen([HELPER, 'exec', '--default', 'node ' + CONTAINER + '/desktop-sdk-contract.mjs'],
                           cwd='/home/jchurch/compliance', stdin=subprocess.PIPE,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    outgoing = threading.Thread(target=relay, args=(sdk.stdout, native.p.stdin), daemon=True)
    incoming = threading.Thread(target=relay, args=(native.p.stdout, sdk.stdin), daemon=True)
    outgoing.start(); incoming.start()
    try:
        code = sdk.wait(timeout=80)
        errors = sdk.stderr.read()
        records = [line.removeprefix('CONTRACT_RESULT ') for line in errors.splitlines() if line.startswith('CONTRACT_RESULT ')]
        assert code == expected and len(records) == 1, errors
        return json.loads(records[0])
    finally:
        if sdk.poll() is None:
            sdk.terminate()
        outgoing.join(timeout=3)
        native.close()
        incoming.join(timeout=3)

brokers = {old_dir / 'herd-windows-bridge', new_dir / 'herd-windows-bridge-0.3.1'}
def owned_brokers():
    found = []
    for entry in Path('/proc').iterdir():
        if entry.name.isdigit():
            try:
                if (entry / 'exe').resolve() in brokers:
                    found.append(int(entry.name))
            except (OSError, RuntimeError):
                pass
    return found

try:
    old = run_sdk(configuration['oldConfigured'], 2)
    assert old['invalid'] and any(item['name'] == 'herd_status' for item in old['invalid'])
    new = run_sdk(configuration['newDefault'], 0)
    assert new['passed'] and new['validSchemas'] and new['sendReceiveReply']
    output = {'passed': True, 'real_claude_app_modified': False, 'real_claude_model_tested': False,
              'official_loader_version': '2.1.2', 'official_sdk_version': '1.32.2',
              'old_manifest_skipped_without_explicit_config': configuration['oldSkipped'],
              'new_defaults_resolved_without_explicit_config': not configuration['newMissing'],
              'old_tool_contract': old, 'new_tool_contract': new,
              'windows_directory': winpath(WIN), 'disposable_mailbox': str(HOME)}
    (EVIDENCE / 'desktop-failure/official-contract.json').write_text(json.dumps(output, indent=2) + '\n')
    print(json.dumps(output, indent=2))
finally:
    deadline = time.monotonic() + 42
    while owned_brokers() and time.monotonic() < deadline:
        time.sleep(.2)
    for pid in owned_brokers():
        os.kill(pid, signal.SIGTERM)
