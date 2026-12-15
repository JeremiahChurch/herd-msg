"""Build local Windows bundles. Never installs or edits harness settings."""
from pathlib import Path
import json
import shutil
import zipfile

import jsonschema

root = Path(__file__).resolve().parent.parent
dist = root / 'dist'
home = '/home/jchurch/herd-windows-receiver/state/windows'
VERSION = '0.3.1'
# WSL can briefly run a stale copy of a program replaced at the same Windows path,
# so each version's bridge has its own file name.
BRIDGE = f'herd-windows-bridge-{VERSION}'
# A local marketplace folder: Claude Code installs plugins only from a marketplace.
market = dist / 'claude-code-plugin'
shutil.rmtree(market, ignore_errors=True)
plugin = market / 'herd-windows-receiver'
(market / '.claude-plugin').mkdir(parents=True)
(plugin / '.claude-plugin').mkdir(parents=True)
(plugin / 'hooks').mkdir()
shutil.copy2(dist / 'herd-windows-receiver.exe', plugin / 'herd-windows-receiver.exe')
shutil.copy2(dist / 'herd-windows-bridge', plugin / BRIDGE)
shutil.copy2(root / 'THIRD_PARTY_NOTICES.txt', plugin / 'THIRD_PARTY_NOTICES.txt')
description = 'Deliver herd-msg mail into each Windows Claude Code session.'
args = ['--distro', 'Ubuntu', '--bridge-windows', '${CLAUDE_PLUGIN_ROOT}/' + BRIDGE, '--home', home.replace('/home/jchurch/', '~/'), '--mode', 'code']
(market / '.claude-plugin' / 'marketplace.json').write_text(json.dumps({
    'name': 'herd-windows', 'description': 'Local herd-msg tools for Windows.', 'owner': {'name': 'Local build for JC'},
    'plugins': [{'name': 'herd-windows-receiver', 'source': './herd-windows-receiver', 'description': description}]}, indent=2) + '\n')
(plugin / '.claude-plugin' / 'plugin.json').write_text(json.dumps({
    'name': 'herd-windows-receiver', 'version': VERSION, 'description': description, 'author': {'name': 'Local build for JC'},
    'mcpServers': {'herd': {'command': '${CLAUDE_PLUGIN_ROOT}/herd-windows-receiver.exe',
                            'args': ['serve', *args, '--start-bridge', '--auto-receive']}}}, indent=2) + '\n')
command = '"${CLAUDE_PLUGIN_ROOT}/herd-windows-receiver.exe" hook ' + ' '.join('"' + a + '"' for a in args)
(plugin / 'hooks' / 'hooks.json').write_text(json.dumps({'hooks': {'SessionStart': [
    {'matcher': 'startup|resume|clear|compact', 'hooks': [{'type': 'command', 'command': command}]}]}}, indent=2) + '\n')
with zipfile.ZipFile(dist / 'herd-windows-claude-code.zip', 'w', zipfile.ZIP_DEFLATED) as z:
    for path in sorted(market.rglob('*')):
        if path.is_file():
            z.write(path, str(path.relative_to(market)))
manifest = {
 'manifest_version': '0.3', 'name': 'herd-windows-receiver',
 'version': VERSION, 'display_name': 'Herd Windows Receiver',
 'description': 'Send durable herd-msg mail and explicitly retrieve replies. Desktop has no background wake channel.',
 'author': {'name': 'Local build for JC'},
 'tools_generated': True,
 'compatibility': {'platforms': ['win32']},
 'user_config': {
  'distro': {'type': 'string', 'title': 'WSL distribution', 'description': 'The WSL distribution hosting the dedicated message bridge.', 'required': False, 'default': 'Ubuntu'},
  'home': {'type': 'string', 'title': 'Dedicated WSL mailbox home', 'description': 'Absolute Linux path to the dedicated mailbox directory used by this bridge.', 'required': False, 'default': home},
  'session': {'type': 'string', 'title': 'Shared application mailbox ID across Desktop chats', 'description': 'A stable application mailbox ID shared by chats using this extension. It does not identify an individual chat.', 'required': False, 'default': 'windows-desktop-jc'}},
 'server': {'type': 'binary', 'entry_point': 'herd-windows-receiver.exe',
  'mcp_config': {'command': '${__dirname}/herd-windows-receiver.exe',
   'args': ['serve', '--mode', 'desktop', '--distro', '${user_config.distro}',
            '--bridge-windows', '${__dirname}/' + BRIDGE, '--start-bridge',
            '--home', '${user_config.home}',
            '--session', '${user_config.session}']}}}
schema = json.loads((root / 'schemas' / 'mcpb-manifest-v0.3.schema.json').read_text())
jsonschema.validate(manifest, schema)
with zipfile.ZipFile(dist / 'herd-windows-desktop.mcpb', 'w', zipfile.ZIP_DEFLATED) as z:
    z.writestr('manifest.json', json.dumps(manifest, indent=2) + '\n')
    z.write(dist / 'herd-windows-receiver.exe', 'herd-windows-receiver.exe')
    z.write(dist / 'herd-windows-bridge', BRIDGE)
    z.write(root / 'THIRD_PARTY_NOTICES.txt', 'THIRD_PARTY_NOTICES.txt')
shutil.copy2(dist / 'herd-windows-desktop.mcpb',
             dist / f'herd-windows-desktop-{manifest["version"]}.mcpb')
print('Built local Claude Code plugin and Desktop extension. Neither is installed.')
