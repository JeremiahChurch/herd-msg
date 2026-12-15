"""Disposable native Windows test harness. Importing does not start a broker."""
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

ROOT = Path(__file__).resolve().parent.parent
PS = '/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe'
CMD = '/mnt/c/Windows/System32/cmd.exe'
BRIDGE = ROOT / 'dist/herd-windows-bridge'
EVIDENCE = ROOT / 'evidence'
EVIDENCE.mkdir(exist_ok=True)
HOME = Path(tempfile.mkdtemp(prefix='herd-win-test-', dir='/home/jchurch'))
WIN = Path('/mnt/c/Users/jerem/AppData/Local/Temp') / ('herd-windows-receiver-test-' + uuid.uuid4().hex[:10])
WIN.mkdir()
WIN_EXE = WIN / 'Claude Extensions' / 'herd-windows-receiver.exe'
WIN_EXE.parent.mkdir()
shutil.copy2(ROOT / 'dist/herd-windows-receiver.exe', WIN_EXE)
def winpath(p):
    return 'C:' + str(p).removeprefix('/mnt/c').replace('/', '\\')
def psquote(s):
    return "'" + str(s).replace("'", "''") + "'"
def rpc(q):
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(12)
        s.connect(str(HOME / 'windows.sock'))
        s.sendall(json.dumps(q).encode() + b'\n')
        response = json.loads(s.makefile('rb').readline())
        if response.get('error'):
            raise RuntimeError(response['error'])
        return response['data']
def broker_rpc(q):
    info = json.loads((HOME / 'socket.json').read_text())
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(12)
        s.connect(info['path'])
        s.sendall(json.dumps({'version': 1, 'caller': {'id': 'operator'}, **q}).encode() + b'\n')
        response = json.loads(s.makefile('rb').readline())
        if response.get('code'):
            raise RuntimeError(response.get('error'))
        return response.get('data')
def new_id():
    return datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S.%f') + '000Z-' + uuid.uuid4().hex
def await_condition(fn, seconds=20):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(.15)
    raise TimeoutError('bounded interop test timed out')
class MCP:
    def __init__(self, route, args, env_script='', bundled=False, resolved=None, protocol_client=True):
        bridge_args = ['--bridge-windows', winpath(WIN_EXE.parent / 'herd-windows-bridge'), '--start-bridge'] if bundled else ['--bridge', str(BRIDGE)]
        tokens = [winpath(WIN_EXE), 'serve', '--distro', 'Ubuntu', *bridge_args, '--home', str(HOME), *args]
        if resolved is not None:
            tokens = [resolved['command'], *resolved['args']]
        invocation = '& ' + ' '.join(psquote(x) for x in tokens)
        if route == 'powershell':
            command = [PS, '-NoProfile', '-NonInteractive', '-Command', env_script + invocation]
        else:
            launcher = WIN / ('receiver-' + uuid.uuid4().hex + '.cmd')
            launcher.write_text('@echo off\n' + ' '.join(chr(34) + token + chr(34) for token in tokens) + '\n')
            command = [CMD, '/d', '/c', winpath(launcher)]
        self.p = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, cwd='/mnt/c/Users/jerem')
        self.lines = queue.Queue()
        if protocol_client:
            threading.Thread(target=lambda: [self.lines.put(line) for line in self.p.stdout], daemon=True).start()
        self.number = 0
        if protocol_client:
            self.call('initialize', {'protocolVersion': '2025-06-18', 'capabilities': {}, 'clientInfo': {'name': 'interop-test', 'version': '1'}})
    def call(self, method, params=None):
        self.number += 1
        self.p.stdin.write(json.dumps({'jsonrpc': '2.0', 'id': self.number, 'method': method, 'params': params or {}}) + '\n')
        self.p.stdin.flush()
        try:
            response = json.loads(self.lines.get(timeout=25))
        except queue.Empty:
            raise RuntimeError('native MCP did not respond; process code ' + str(self.p.poll()) + (': ' + self.p.stderr.read() if self.p.poll() is not None else ''))
        if 'error' in response:
            raise RuntimeError(str(response['error']))
        return response['result']
    def tool(self, name, **arguments):
        result = self.call('tools/call', {'name': name, 'arguments': arguments})
        if result.get('isError'):
            raise RuntimeError(result['content'][0]['text'])
        return json.loads(result['content'][0]['text'])
    def close(self):
        self.p.stdin.close()
        try:
            self.p.wait(timeout=12)
        except subprocess.TimeoutExpired:
            self.p.terminate()
            self.p.wait(timeout=5)
        assert self.p.returncode == 0, self.p.stderr.read()
