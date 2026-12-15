"""Build local Windows bundles. Never installs or edits harness settings."""
from pathlib import Path
import json
import shutil
import zipfile

import jsonschema

root = Path(__file__).resolve().parent.parent
dist = root / 'dist'
bridge = str(dist / 'herd-windows-bridge')
home = '/home/jchurch/herd-windows-receiver/state/windows'
plugin = dist / 'claude-code-plugin'
(plugin / '.claude-plugin').mkdir(parents=True, exist_ok=True)
(plugin / 'hooks').mkdir(exist_ok=True)
shutil.copy2(dist / 'herd-windows-receiver.exe', plugin / 'herd-windows-receiver.exe')
shutil.copy2(root / 'THIRD_PARTY_NOTICES.txt', plugin / 'THIRD_PARTY_NOTICES.txt')
args = ['--distro', 'Ubuntu', '--bridge', bridge, '--home', home, '--mode', 'code']
manifest = {'name': 'herd-windows-receiver', 'version': '0.1.0',
            'description': 'Local experimental Windows herd-msg receiver.',
            'mcpServers': {'herd-windows-receiver': {
                'command': '${CLAUDE_PLUGIN_ROOT}/herd-windows-receiver.exe',
                'args': ['serve', *args, '--auto-receive']}}}
(plugin / '.claude-plugin' / 'plugin.json').write_text(json.dumps(manifest, indent=2) + '\n')
command = '"${CLAUDE_PLUGIN_ROOT}/herd-windows-receiver.exe" hook ' + ' '.join('"' + a + '"' for a in args)
hooks = {name: [{'hooks': [{'type': 'command', 'command': command}]}]
         for name in ['SessionStart', 'UserPromptSubmit', 'PreToolUse', 'PostToolUse', 'PermissionRequest', 'Stop']}
(plugin / 'hooks' / 'hooks.json').write_text(json.dumps({'hooks': hooks}, indent=2) + '\n')
with zipfile.ZipFile(dist / 'herd-windows-claude-code.zip', 'w', zipfile.ZIP_DEFLATED) as z:
    for path in sorted(plugin.rglob('*')):
        if path.is_file():
            z.write(path, str(path.relative_to(plugin)))
manifest = {
 'manifest_version': '0.3', 'name': 'herd-windows-receiver',
 'version': '0.2.2', 'display_name': 'Herd Windows Receiver',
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
            '--bridge-windows', '${__dirname}/herd-windows-bridge', '--start-bridge',
            '--home', '${user_config.home}',
            '--session', '${user_config.session}']}}}
schema = json.loads((root / 'schemas' / 'mcpb-manifest-v0.3.schema.json').read_text())
jsonschema.validate(manifest, schema)
with zipfile.ZipFile(dist / 'herd-windows-desktop.mcpb', 'w', zipfile.ZIP_DEFLATED) as z:
    z.writestr('manifest.json', json.dumps(manifest, indent=2) + '\n')
    z.write(dist / 'herd-windows-receiver.exe', 'herd-windows-receiver.exe')
    z.write(dist / 'herd-windows-bridge', 'herd-windows-bridge')
    z.write(root / 'THIRD_PARTY_NOTICES.txt', 'THIRD_PARTY_NOTICES.txt')
shutil.copy2(dist / 'herd-windows-desktop.mcpb',
             dist / f'herd-windows-desktop-{manifest["version"]}.mcpb')
print('Built local Claude Code plugin and Desktop extension. Neither is installed.')
