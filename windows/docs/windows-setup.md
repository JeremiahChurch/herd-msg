ready: 0.3.1

1. In Claude Desktop, open **Settings > Extensions > Advanced settings > Install Extension** and select `C:\Users\jerem\Downloads\herd-windows-desktop-0.3.1.mcpb`. Keep the defaults and keep **Herd Windows Receiver On**. Expect version **0.3.1**. Then restart Claude. The new receiver replaces an older bridge by itself.
2. Open a fresh **Chat** and ask: **Call herd_status and show receiver_version, bridge_version, address and client_name.** Approve the tool prompt. Expect `receiver_version=0.3.1`, `bridge_version=0.3.1`, address `windows-desktop-jc@windows-receiver`, and the Desktop client name.

## Code tab plugin

Claude installs plugins only from a Windows drive path, not from a WSL share. Keep the plugin folder at `C:\Users\jerem\Downloads\herd-windows-claude-code`; Claude reads updates from it. First install, in PowerShell:

```powershell
claude plugin marketplace add C:\Users\jerem\Downloads\herd-windows-claude-code
claude plugin install herd-windows-receiver@herd-windows
```

Moving from the 0.3.0 folder (`herd-windows-claude-code-0.3.0`) to this one: run `claude plugin marketplace remove herd-windows` first, then the two commands above.

Claude runs the plugin straight from that folder, so a later version only replaces the folder's contents. Restart Claude after any of these. Each new Code session is then addressable by its title, and mail arrives by itself. To remove it: `claude plugin uninstall herd-windows-receiver@herd-windows`.

## Notes

The local extension supplies nine tools. **Herdr_read-only** is a separate connector. No relink, manual bridge startup or remote installation is needed.

To give a chat its own mailbox, tell it once: **Use the herd mailbox "lawsuit" in this chat.** Peers then write to `windows-lawsuit@windows-receiver`. Names use letters, digits and hyphens. Chats using the same name share its mail. A named mailbox stays reachable while Claude is open and for seven days after its last use; using it again reopens it.

Unread mail stays queued until a chat checks that mailbox, including while Claude is closed for up to 24 hours. Mail a chat has retrieved but not acknowledged can still expire after an hour or when Claude closes.

If it still disconnects, say **still disconnected**. The receiver log can be read directly without asking you to inspect it.

Claude runs one copy of the extension for Code and Cowork sessions and another for Chat. Version 0.2.2 gave each copy its own private binding, so the bridge refused the second copy with "another Windows receiver owns this conversation". In 0.2.3 all copies for one mailbox share a binding. Right after the update the first start can take up to 20 seconds while the old copy's claim lapses.

Desktop still retrieves messages through explicit tool calls. Chats without a name share one application mailbox. Incoming remote messages require operator release while auto-run is off.
