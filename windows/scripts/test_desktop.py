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
with zipfile.ZipFile(ROOT / 'dist/herd-windows-desktop-0.3.2.mcpb') as archive:
    for name, bundled in [('herd-windows-receiver.exe', 'herd-windows-receiver.exe'), ('herd-windows-bridge', 'herd-windows-bridge-0.3.2')]:
        (WIN_EXE.parent / name).write_bytes(archive.read(bundled))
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
    # Claude runs one copy for Code and Cowork sessions and another for Chat.
    twin = MCP('powershell', ['--mode', 'desktop', '--session', 'desktop-one'], bundled=True)
    processes.append(twin)
    assert twin.tool('herd_status')['address'] == a.tool('herd_status')['address']
    shared = b.tool('herd_send', to='desktop-one', body='Either copy can retrieve this')
    got = twin.tool('herd_wait')['work']
    assert got['id'] == shared['id']
    processes.remove(twin)
    twin.close()
    a.tool('herd_acknowledge', attempt=got['attempt'])
    again = b.tool('herd_send', to='desktop-one', body='The remaining copy still receives')
    got = a.tool('herd_wait')['work']
    assert got['id'] == again['id']
    a.tool('herd_acknowledge', attempt=got['attempt'])
    results.append('Two simultaneous copies served one mailbox, and the remaining copy kept receiving after the other closed.')
    # Two chats in one process, each with its own mailbox.
    assert a.tool('herd_status', mailbox='alpha')['address'] == 'windows-alpha@windows-receiver'
    assert a.tool('herd_status', mailbox='beta')['shared_mailbox'] is False
    assert a.tool('herd_status')['address'] == 'desktop-one@windows-receiver'
    named = b.tool('herd_send', to='windows-alpha', body='For alpha only')
    got = a.tool('herd_wait', mailbox='alpha')['work']
    assert got['id'] == named['id']
    assert a.tool('herd_inbox', mailbox='beta')['work'] is None and a.tool('herd_inbox')['work'] is None
    try:
        a.tool('herd_read', mailbox='beta', id=named['id'])
        raise AssertionError('beta read mail addressed to alpha')
    except RuntimeError as error:
        assert 'does not belong' in str(error)
    answer = a.tool('herd_reply', mailbox='alpha', id=named['id'], body='From alpha')
    back = b.tool('herd_wait')['work']
    assert back['id'] == answer['id'] and b.tool('herd_read', id=answer['id'])['sender_id'] == 'windows-alpha'
    b.tool('herd_acknowledge', attempt=back['attempt'])
    results.append('Two named mailboxes in one process received only their own mail, and a reply carried the mailbox that sent it.')
    # One chat waiting for mail must not hold up another chat's call.
    a.number += 2
    for number, name, arguments in [(a.number - 1, 'herd_wait', {'mailbox': 'beta'}), (a.number, 'herd_status', {})]:
        a.p.stdin.write(json.dumps({'jsonrpc': '2.0', 'id': number, 'method': 'tools/call', 'params': {'name': name, 'arguments': arguments}}) + '\n')
    a.p.stdin.flush()
    assert [json.loads(a.lines.get(timeout=25))['id'] for _ in range(2)] == [a.number, a.number - 1]
    results.append('A status call finished while another chat was still waiting for mail.')
    for pid in owned_brokers():
        os.kill(pid, signal.SIGTERM)
    await_condition(lambda: safely(lambda: a.tool('herd_status')['address'] == 'desktop-one@windows-receiver'))
    assert a.tool('herd_read', id=sent['id'])['state'] == 'injected'
    results.append('Native heartbeat restarted only the disposable dedicated broker after its process exited; accepted mail survived.')
    # Restart the application. No chat reopens alpha before mail arrives for it.
    unread = b.tool('herd_send', to='windows-alpha', body='Unread when the application closed')
    processes.remove(a)
    a.close()
    time.sleep(18)
    assert b.tool('herd_read', id=unread['id'])['state'] == 'queued'
    a = MCP('powershell', ['--mode', 'desktop', '--session', 'desktop-one'], bundled=True)
    processes.append(a)
    await_condition(lambda: any(p['ID'] == 'windows-alpha' and p['State'] == 'live' for p in b.tool('herd_peers')))
    later = b.tool('herd_send', to='windows-alpha', body='After a restart')
    for expected in [unread, later]:
        got = a.tool('herd_inbox', mailbox='windows-alpha')['work']
        assert got['id'] == expected['id']
        a.tool('herd_acknowledge', mailbox='alpha', attempt=got['attempt'])
    results.append('A named mailbox became reachable again after its application restarted, before any chat reopened it. Mail left unread across the restart was kept and returned first.')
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
