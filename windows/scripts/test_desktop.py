"""Exercise the extracted Desktop bundle with native Windows client processes.

This is a protocol client, not the live Claude app. No live settings or links change.
"""
import json
import os
from pathlib import Path
import shutil
import signal
import time
import zipfile

from interop_support import ROOT, EVIDENCE, HOME, WIN, WIN_EXE, MCP, await_condition, winpath

# The production manifest resolves both executables inside the installed bundle.
with zipfile.ZipFile(ROOT / 'dist/herd-windows-desktop-0.2.2.mcpb') as archive:
    for name in ['herd-windows-receiver.exe', 'herd-windows-bridge']:
        (WIN_EXE.parent / name).write_bytes(archive.read(name))
bridge_binary = WIN_EXE.parent / 'herd-windows-bridge'

def owned_brokers():
    matches = []
    for entry in Path('/proc').iterdir():
        if not entry.name.isdigit():
            continue
        try:
            if (entry / 'exe').resolve() == bridge_binary:
                matches.append(int(entry.name))
        except (OSError, RuntimeError):
            pass
    return matches

def safely(fn):
    try:
        return fn()
    except (RuntimeError, OSError):
        return False

processes = []
results = []
try:
    assert not (HOME / 'config.json').exists()
    a = MCP('powershell', ['--mode', 'desktop', '--session', 'desktop-one'], bundled=True)
    processes.append(a)
    first = a.tool('herd_status')
    assert first['address'] == 'desktop-one@windows-receiver'
    assert first['background_wake'] is False and first['conversation_identity'] is False
    assert first['client_name'] == 'interop-test'
    assert len(a.call('tools/list')['tools']) == 9
    results.append('Extracted bundle started its own fresh dedicated WSL mailbox from a Windows path containing spaces, without a foreground terminal or source bridge path.')
    b = MCP('cmd', ['--mode', 'desktop', '--session', 'desktop-two'], bundled=True)
    processes.append(b)
    assert len(owned_brokers()) == 1
    results.append('A second native Windows receiver attached to the same dedicated broker without creating another process.')
    sent = a.tool('herd_send', to='desktop-two', body='Desktop bundle exchange café 雪')
    incoming = b.tool('herd_wait')
    assert incoming['work']['id'] == sent['id']
    reply = b.tool('herd_reply', id=sent['id'], body='Attributed Desktop reply')
    replay = b.tool('herd_reply', id=sent['id'], body='Attributed Desktop reply', request_id=reply['id'])
    assert replay['id'] == reply['id']
    back = a.tool('herd_wait')['work']
    assert back['id'] == reply['id']
    stored = a.tool('herd_read', id=reply['id'])
    assert stored['parent_id'] == sent['id'] and stored['recipient'] == 'desktop-one'
    assert stored['hop'] == 1
    a.tool('herd_acknowledge', attempt=back['attempt'])
    await_condition(lambda: a.tool('herd_read', id=sent['id'])['state'] == 'injected')
    results.append('One-call send, bounded wait, exact-parent reply, automatic retrieval acknowledgment and same-ID reply retry passed.')
    for pid in owned_brokers():
        os.kill(pid, signal.SIGTERM)
    await_condition(lambda: safely(lambda: a.tool('herd_status')['address'] == 'desktop-one@windows-receiver'))
    assert a.tool('herd_read', id=sent['id'])['state'] == 'injected'
    results.append('Native heartbeat restarted only the disposable dedicated broker after its process exited; accepted mail survived.')
    for process in processes:
        process.close()
    processes.clear()
    await_condition(lambda: not owned_brokers(), 42)
    results.append('All native clients exited on stdin close, and their owned broker stopped itself after its idle timeout.')
    output = {'passed': True, 'real_claude_tested': False, 'windows_directory': winpath(WIN), 'disposable_mailbox': str(HOME), 'results': results}
    (EVIDENCE / 'desktop.json').write_text(json.dumps(output, indent=2) + '\n')
    print(json.dumps(output, indent=2))
finally:
    for process in processes:
        try:
            process.close()
        except Exception:
            pass
    deadline = time.monotonic() + 42
    while owned_brokers() and time.monotonic() < deadline:
        time.sleep(.2)
    for pid in owned_brokers():
        os.kill(pid, signal.SIGTERM)
