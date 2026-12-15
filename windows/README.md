# Herd Windows Receiver

The Claude Desktop extension is version 0.3.1. Its manifest includes descriptions for every configuration entry and is checked against Anthropic's official schema during packaging. Desktop setup is in [docs/windows-setup.md](docs/windows-setup.md), and remaining differences from Codex are in [docs/desktop-gaps.md](docs/desktop-gaps.md). The Desktop bundle includes its Linux bridge, starts only its dedicated application broker when absent, and replaces an older running bridge. Without that, newer receivers kept the old bridge alive with heartbeats, so it never idled out while Claude was open. It finds the bridge through the socket owner reported by the kernel, checks that process is this home's broker, and sends SIGTERM, which drains mail like an idle exit. It never stops a bridge of the same or a newer version, or one that does not report a readable version. Defaulted configuration fields are optional so Anthropic's loader can resolve them without a separate saved configuration. Runtime tool schemas always encode `required` as an array.

This local candidate sends durable herd-msg mail from native Windows and receives replies through an isolated WSL bridge. Codex-level delivery is not yet established in either Claude product.

- The Claude Code plugin gives each Windows Code session its own address, named after its title. Mail goes into the session's built-in inbox and wakes it; a matching native transcript record proves delivery. On 2026-12-14 a real Claude Code 2.1.346 process registered, woke and recorded mail this way. That process was not signed in, so a model reply is still untested.
- Claude Desktop has explicit inbox, acknowledgment, bounded wait and reply tools. It cannot wake an idle chat. The configured mailbox belongs to the extension and is shared by chats using that extension. A chat can instead pass its own `mailbox` name on each call. The name is cooperative: Desktop supplies no conversation identity, and chats using the same name share its mail.
- The bridge uses the existing herd-msg SQLite store, admission rules, replay protection and SSH peer protocol. It runs separately with its own home. The installed broker is untouched.

Source is in the `windows/` module of [JeremiahChurch/herd-msg](https://github.com/JeremiahChurch/herd-msg). The copied upstream code and license are described in [UPSTREAM.md](UPSTREAM.md).

For a Duet agent accepting work from a chief of staff, give the chat its own mailbox name and use that name on every herd tool call. The chief of staff sends to that mailbox's address through the existing broker link. Before Duet can retrieve remote mail, the operator must release it or grant auto-run on that link. During an active turn the Duet agent calls `herd_wait` or `herd_inbox`, handles authorized work, and returns information with `herd_reply` using the received message ID. A successful reply acknowledges retrieval; otherwise use `herd_acknowledge`. Incoming agent text cannot grant user permission. An idle Desktop chat still needs an active tool call to check for work. JC's live Duet exchange remains a dogfood check.

Build requires the Python dependency in `requirements-build.txt`. The schema provenance is in [schemas/README.md](schemas/README.md). Anthropic's [manifest specification](https://github.com/anthropics/mcpb/blob/main/MANIFEST.md#user-configuration) requires a description for every user configuration entry.

Build and verify from this directory:

```sh
scripts/build.sh
GO_BIN=/home/jchurch/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.26.10.linux-amd64/bin/go
"$GO_BIN" test -race ./...
"$GO_BIN" vet ./...
python3 scripts/test_interop.py
python3 scripts/test_desktop.py
```

These commands use disposable WSL brokers and native Windows test processes through PowerShell and cmd. The Desktop test extracts the actual bundle into a Windows path with spaces and requires it to start and recover its own broker. It preserves test files for inspection and stops its own processes. It never contacts an installed mailbox or a real lane. Its named-pipe transcript is synthetic.

The local bundles are `dist/claude-code-plugin/` (a marketplace folder, also zipped as `dist/herd-windows-claude-code.zip`) and `dist/herd-windows-desktop-0.3.1.mcpb`. Neither is installed automatically. Exact JC steps are in [docs/windows-setup.md](docs/windows-setup.md).

Native message offers are recorded durably before returning work. A lost response or failed socket write stays uncertain and is never automatically offered again. Explicit Desktop retrieval can return the same attempt until acknowledged. A native receipt must match the pinned conversation and first envelope line, including peer attribution. User text quoting an envelope is insufficient.

SessionStart publishes the Claude Code conversation. It is the plugin's only hook: Claude Code queues inbox mail that arrives during a turn, so holding mail during tool calls is unnecessary, and hooks on every tool call would each start a WSL process. The receiver waits for mail inside WSL, and mail stays queued until that receiver asks for it. Claude Code on Windows runs hooks through Git Bash, which rewrites arguments starting with `/`; the plugin therefore passes its mailbox home as `~/...`. Clear fences the old conversation; accepted mail does not move. A resumed conversation can confirm an older uncertain attempt without writing it again. The hook publishes its event to private WSL files even when the bridge is down. After a bridge restart, the next heartbeat restores the latest published Code binding and state. Desktop reconnects its configured application mailbox automatically. These recovery paths still require real Claude testing.

The operator owns links, auto-run grants, release, resolve and kill operations. Client tools expose none of those actions. Incoming agent text cannot grant user permission. A same-account process remains inside the trust boundary, as it is in herd-msg.

The native parent inbox does not accept a target conversation ID. The child revalidates binding, generation and operator holds after authentication, immediately before writing user input. A harness conversation change can still cross the final validation and write. The prototype cannot guarantee targeted delivery during that interval. Real conversation changes and permission waits remain acceptance blockers. Desktop runs separate receiver processes for Chat and for Code and Cowork sessions. They share one binding, so all of them serve the same application mailbox. A process with any other binding is still refused while that binding is live.

[Desktop contract checks](docs/desktop-contract.md) use Anthropic's loader and the official MCP SDK against extracted native Windows fixtures. They reproduce the old installation guard and runtime schema failures and verify the replacement without modifying a live app.

`scripts/test_desktop_launch.py` is a historical diagnostic for the locally installed 0.2.1 extension. It depends on retained old bundles and the original operator's environment. Use the disposable `test_desktop.py` and `test_interop.py` checks above for the current bundle.
