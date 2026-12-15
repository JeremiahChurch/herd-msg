"""Run native Windows processes through PowerShell and cmd with disposable WSL mail.

The pipe fixture is not Claude. Its synthetic transcript proves transport only.
No account, installed mailbox, settings, service or real lane is used.
"""
from pathlib import Path
import datetime
import hashlib
import json
import os
import queue
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import uuid

from interop_support import (ROOT, PS, CMD, BRIDGE, EVIDENCE, HOME, WIN, WIN_EXE, winpath, psquote, rpc, broker_rpc, new_id, await_condition, MCP)

results = []
processes = []
log = (EVIDENCE / 'interop-bridge.log').open('w')
env = dict(os.environ, HERD_MSG_HOME=str(HOME))
broker = subprocess.Popen([str(BRIDGE), 'broker', '--home', str(HOME)], stdout=log, stderr=log, env=env)
try:
    await_condition(lambda: (HOME / 'windows.sock').exists(), 10)
    a = MCP('powershell', ['--mode', 'desktop', '--session', 'powershell-desktop', '--name', 'powershell-desktop']); processes.append(a)
    b = MCP('cmd', ['--mode', 'desktop', '--session', 'cmd-desktop', '--name', 'cmd-desktop']); processes.append(b)
    assert len(a.call('tools/list')['tools']) == 9
    assert a.tool('herd_status')['session'] == 'powershell-desktop'
    assert b.tool('herd_status')['session'] == 'cmd-desktop'
    results.append('Native Windows executable initialized MCP through powershell.exe and cmd.exe.')
    request_id = a.tool('herd_new_id')['request_id']
    sent = a.tool('herd_send', request_id=request_id, to='cmd-desktop', body='Windows Unicode: café 雪; literal $() `quotes` & |')
    again = a.tool('herd_send', request_id=request_id, to='cmd-desktop', body='Windows Unicode: café 雪; literal $() `quotes` & |')
    assert sent['id'] == again['id']
    work = await_condition(lambda: b.tool('herd_inbox').get('work'))
    assert 'café 雪' in work['envelope']
    assert b.tool('herd_inbox')['work']['attempt'] == work['attempt']
    b.tool('herd_acknowledge', attempt=work['attempt'])
    await_condition(lambda: b.tool('herd_read', id=sent['id'])['state'] == 'injected', 20)
    response_id = b.tool('herd_new_id')['request_id']
    reply = b.tool('herd_send', request_id=response_id, to='powershell-desktop@windows-receiver', body='Reply from native cmd process', parent_id=sent['id'])
    back = await_condition(lambda: a.tool('herd_inbox').get('work'))
    a.tool('herd_acknowledge', attempt=back['attempt'])
    assert a.tool('herd_read', id=reply['id'])['parent_id'] == sent['id']
    results.append('Native Windows send, repeated request, Unicode, explicit retrieval acknowledgment and attributed reply passed through the durable WSL broker.')
    try:
        a.tool('herd_send', request_id=a.tool('herd_new_id')['request_id'], to='missing-session', body='must fail')
        raise AssertionError('unknown target accepted')
    except RuntimeError:
        pass
    results.append('Unknown target returned a tool error.')
    # Native named-pipe transport. The fixture deliberately is not a Claude client.
    pipe_name = 'herd-win-fixture-' + uuid.uuid4().hex
    pipe_path = '\\\\.\\pipe\\' + pipe_name
    transcript = WIN / 'synthetic-transcript.jsonl'
    capture = WIN / 'synthetic-capture.json'
    fixture = WIN / 'pipe-fixture.ps1'
    fixture.write_text("""$ErrorActionPreference = 'Stop'
$pipe = New-Object System.IO.Pipes.NamedPipeServerStream(%s, [System.IO.Pipes.PipeDirection]::InOut, 1, [System.IO.Pipes.PipeTransmissionMode]::Byte, [System.IO.Pipes.PipeOptions]::Asynchronous)
try {
 if (-not $pipe.WaitForConnectionAsync().Wait(25000)) { throw 'fixture connection timeout' }
 $reader = New-Object System.IO.StreamReader($pipe, [System.Text.Encoding]::UTF8)
 $auth = $reader.ReadLineAsync(); if (-not $auth.Wait(10000)) { throw 'auth timeout' }
 $message = $reader.ReadLineAsync(); if (-not $message.Wait(10000)) { throw 'message timeout' }
 $inputMessage = $message.Result | ConvertFrom-Json
 $authMessage = $auth.Result | ConvertFrom-Json
 if ($authMessage.type -ne 'auth' -or $authMessage.token -ne 'test-only-synthetic-token') { throw 'bad fixture auth' }
 $record = @{type='user';sessionId='synthetic-code-session';origin=@{kind='peer'};message=@{content=('Another Claude session sent a message:' + [char]10 + $inputMessage.message.content)}}
 [System.IO.File]::WriteAllText(%s, (($record | ConvertTo-Json -Depth 10 -Compress) + [char]10), (New-Object System.Text.UTF8Encoding($false)))
 [System.IO.File]::WriteAllText(%s, (@{type=$inputMessage.type;content=$inputMessage.message.content} | ConvertTo-Json -Compress), (New-Object System.Text.UTF8Encoding($false)))
} finally { $pipe.Dispose() }
""" % (psquote(pipe_name), psquote(winpath(transcript)), psquote(winpath(capture))))
    fixture_p = subprocess.Popen([PS, '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-File', winpath(fixture)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    env_script = '$env:CLAUDE_CODE_MESSAGING_SOCKET=' + psquote(pipe_path) + ';$env:CLAUDE_CODE_MESSAGING_TOKEN=\'test-only-synthetic-token\';'
    c = MCP('powershell', ['--mode', 'code', '--auto-receive'], env_script); processes.append(c)
    binding = hashlib.sha256((pipe_path + '\x00test-only-synthetic-token').encode()).hexdigest()
    def native_hook(event):
        invocation = env_script + '& ' + ' '.join(psquote(x) for x in [winpath(WIN_EXE), 'hook', '--distro', 'Ubuntu', '--bridge', str(BRIDGE), '--home', str(HOME), '--mode', 'code', '--name', 'synthetic-code-session'])
        p = subprocess.run([PS, '-NoProfile', '-NonInteractive', '-Command', invocation], input=json.dumps({'hook_event_name': event, 'session_id': 'synthetic-code-session', 'transcript_path': winpath(transcript)}) + '\n', capture_output=True, text=True, timeout=25, cwd='/mnt/c/Users/jerem')
        assert p.returncode == 0, p.stderr
        assert not p.stdout.strip(), 'hook polluted stdout'
    native_hook('SessionStart')
    native_hook('UserPromptSubmit')
    code_id = a.tool('herd_new_id')['request_id']
    a.tool('herd_send', request_id=code_id, to='synthetic-code-session', body='SYNTHETIC PIPE TRANSPORT ONLY')
    time.sleep(2)
    state = a.tool('herd_read', id=code_id)
    assert state['state'] == 'queued' and not state['attempts']
    native_hook('Stop')
    await_condition(lambda: capture.exists(), 20)
    fixture_p.wait(timeout=10)
    assert fixture_p.returncode == 0, fixture_p.stderr.read()
    await_condition(lambda: a.tool('herd_read', id=code_id)['state'] == 'injected', 20)
    results.append('Synthetic Code fixture: native SessionStart, UserPromptSubmit and Stop hooks published state; working held mail; a native named pipe received auth/user frames; matching synthetic peer transcript confirmed admission. This is not a real Claude test.')
    broker.terminate(); broker.wait(timeout=15)
    broker = subprocess.Popen([str(BRIDGE), 'broker', '--home', str(HOME)], stdout=log, stderr=log, env=env)
    def recovered():
        try:
            return c.tool('herd_status').get('session') == 'synthetic-code-session' and a.tool('herd_status').get('session') == 'powershell-desktop'
        except (RuntimeError, OSError):
            return False
    await_condition(recovered, 20)
    assert a.tool('herd_read', id=code_id)['state'] == 'injected'
    results.append('Dedicated bridge restart restored the live native Code binding from published hooks and preserved the accepted message. Desktop reconnected its application mailbox.')
    for p in processes:
        p.close()
    processes.clear()
    results.append('All native MCP test processes exited normally on stdin close.')
    out = {'passed': True, 'windows_test_directory': winpath(WIN), 'disposable_mailbox': str(HOME), 'results': results, 'real_claude_tested': False}
    (EVIDENCE / 'interop.json').write_text(json.dumps(out, indent=2) + '\n')
    print(json.dumps(out, indent=2))
finally:
    for p in processes:
        try:
            p.close()
        except Exception:
            pass
    broker.terminate()
    try:
        broker.wait(timeout=15)
    except subprocess.TimeoutExpired:
        broker.kill(); broker.wait(timeout=5)
    log.close()
    # Retain fixtures and disposable mail for inspection. No processes stay running.
