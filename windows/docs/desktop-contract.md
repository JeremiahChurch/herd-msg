The contract test reproduces both 0.2.0 failures and verifies a native Windows receiver from the replacement bundle. It does not install or modify the real Claude app.

Anthropic MCPB 2.1.2 checks required user values before merging defaults. The old manifest is skipped with an empty saved configuration; the replacement resolves all defaults. The official MCP SDK 1.32.2 rejects the old `tools/list` response because five `required` values are null. The replacement publishes nine valid schemas and passes status, send, receive, reply and parent attribution through the official client.

Run Node dependencies only through the devcontainer helper:

```sh
/home/jchurch/compliance/bin/claude-devcontainer exec --default "npm install --prefix /tmp/herd-desktop-contract --ignore-scripts --no-audit --no-fund @anthropic-ai/mcpb@2.1.2 @modelcontextprotocol/sdk@1.32.2 ajv@8.20.0"
python3 scripts/test_desktop_contract.py
```

The test requires the preserved 0.2.0 bundle and the newly built 0.2.2 bundle under `dist/`. It extracts each to a temporary Windows folder, uses isolated WSL mailbox homes, resolves the command with the official loader, and connects the official SDK over a direct relay to the native Windows process. No synthetic initialization precedes the SDK handshake. The SDK also compiles each accepted schema with Ajv. Results are written to `evidence/desktop-failure/official-contract.json`. Test-owned brokers exit after the receivers close.

`python3 -B scripts/test_desktop_launch.py` reproduces Desktop's binary launch. It reads the installed manifest, Desktop's operating-system environment allowlist and the receiver log's MCP PATH. The installed MSIX launch code selects `C:\Windows\System32` as its working directory. The PowerShell relay starts the receiver directly with that command, environment and directory; it adds no protocol initialization. The official loader resolves the manifest and the official MCP client discovers tools and calls status.

This launch test starts the unchanged installed 0.2.1 executable once to reproduce the error. It then tests the extracted 0.2.2 bundle with a disposable copy of the exact legacy bridge executable and with a fresh mailbox. Finally it uses the real mailbox arguments for tool discovery and status only, temporarily binding and disconnecting the application session without sending messages. Installed app files, settings, links and the existing running broker are unchanged. Only operating-system environment values are retained. Results are written to `evidence/desktop-startup/launch-result.json` and `launch-profile.json`. The legacy bridge must already be running at the dedicated live home, and the test stops only its own broker copies.

The compatibility client accepts the legacy bridge's unregistered-binding response as liveness, then performs the normal binding validation. It fills missing status diagnostics from the broker's read-only snapshot. When the legacy bridge rejects the newer reply operation, the client uses its authorized read, send and acknowledgment operations with the same stable message ID and parent checks. The installed broker remains running throughout.

[Anthropic's configuration helper](https://github.com/anthropics/mcpb/blob/d66d732877559cc1bb2f3621803cfa7d04c3af7c/src/shared/config.ts) checks `hasRequiredConfigMissing` before merging manifest defaults. This is why required defaulted fields prevented automatic enablement during installation.
