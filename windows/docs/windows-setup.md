ready: 0.2.2

1. In Claude Desktop, open **Settings > Extensions > Advanced settings > Install Extension** and select `C:\Users\jerem\Downloads\herd-windows-desktop-0.2.2.mcpb`. Keep the defaults and keep **Herd Windows Receiver On**. Expect version **0.2.2** and its server to stay connected.
2. Open a fresh **Chat** and ask: **Call herd_status and show receiver_version, address and client_name.** Approve the tool prompt. Expect `receiver_version=0.2.2`, address `windows-desktop-jc@windows-receiver`, and the Desktop client name.

The local extension supplies nine tools. **Herdr_read-only** is a separate connector. No relink, manual bridge startup or remote installation is needed.

If it still disconnects, say **still disconnected**. The receiver log can be read directly without asking you to inspect it.

Version 0.2.2 reuses the older dedicated bridge already running for this mailbox. Version 0.2.1 incorrectly rejected that bridge's response to its new health check and then failed to start a second broker because the first held the mailbox lock. The existing broker does not need to be stopped or replaced.

Desktop still retrieves messages through explicit tool calls and shares one application mailbox across chats. Incoming remote messages require operator release while auto-run is off.
