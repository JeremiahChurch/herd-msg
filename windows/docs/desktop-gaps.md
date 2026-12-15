The verified Codex daemon mailbox supplies the durable comparison. Current hc Codex uses a separate native-terminal adapter. [Its installed help](/home/jchurch/.claude/herd-briefs/monday-batch-2026-12-07/mon14-herd-windows-receiver-core-help.txt) explicitly disclaims durable inboxes, deduplication, reply IDs and delivery proof. Desktop currently has an extension tool connection and no verified native chat ingress.

| Gap | Codex does | Claude Desktop does now | Can our side close it locally? |
| --- | --- | --- | --- |
| Idle reception | Delivers admitted input and starts a turn | Receives only through `herd_inbox` or a 15-second `herd_wait` during an active call | No verified Desktop wake/input interface; requires client support. |
| Conversation identity, clear and resume | Addresses a saved thread ID and fences replacements | Uses one configured application mailbox, or a mailbox name the user gives a chat | No verified Desktop chat ID is exposed. Names route mail but are cooperative; they cannot prove or isolate a chat. |
| Busy, approval and completion state | Reports harness lifecycle to herdr | Reports receiver connection only, with `harness_state=not_observed` | No verified Desktop lifecycle feed; explicit tool retrieval preserves the client's tool approval boundary but is not automatic lifecycle integration. |
| Admission and draft evidence | Proves native input admission from recorded history and preserves drafts | Proves tool retrieval through acknowledgment or a reply; never types into a composer | No verified Desktop admission-history interface; actual client behavior still needs JC's check. |
| Live WSL routing | Uses established broker links | JC's existing forward link to `jc-devbox` is reachable; replies use supported polling and incoming remote mail requires operator release | No new link is needed; a real cross-machine Desktop exchange remains unverified. |
| Core addresses | hc Codex uses native terminal addresses through its adapter | Desktop exposes durable mailbox addresses only | A durable core bridge requires a verified identity/admission interface and a live acceptance trial; the installed core adapter does not supply those guarantees. |
| Real client acceptance | Has verified live harness exchanges | Desktop enabled 0.2.1 but its startup rejected an older bridge; 0.2.2 passes the same command arguments, environment and directory with the existing mailbox through the official client | JC must update the installed extension and observe the live Desktop chat. |

Locally closed gaps:

- Startup: the extension includes its Linux bridge, starts its dedicated broker, initializes a fresh mailbox, reconnects after that broker exits, and keeps uncommitted outbound mail transferring after clients disappear, and lets an owned broker exit once neither is needed. No foreground WSL terminal is needed.
- Packaging and paths: both executables are bundled; native Windows tests use an extracted bundle in a path containing spaces. The manifest is checked against Anthropic's schema during packaging.
- Sending and replies: a new send generates its own durable ID; errors retain a retry ID; `herd_reply` selects the original sender and parent and acknowledges retrieved Desktop mail. Same-ID retries remain deduplicated.
- Active waiting: `herd_wait` waits up to 15 seconds during an active tool call and can acknowledge a prior attempt. It is not an idle-chat wake channel.
- Diagnostics: `herd_status` identifies the actual mailbox, machine, linked-peer count, pending and held counts, actual client name/version and whether that client advertised sampling.

[The MCP lifecycle specification](https://modelcontextprotocol.io/specification/2025-06-18/basic/lifecycle) defines initialization and capability negotiation for a client connection; it does not supply a Desktop conversation identifier. [The sampling specification](https://modelcontextprotocol.io/specification/2025-06-18/client/sampling) requires the client to advertise sampling and describes client control and human review. A sampling capability is not evidence that a server can append input to the current Desktop chat. This extension does not attempt that substitution.
