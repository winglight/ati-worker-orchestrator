# Native Codex session verification

Verified on 2026-11-12 with the existing container image
`ati-local-agent:codex-arm64-381b47375eb91384`, `codex-cli 0.160.0`.
The native server selected `gpt-6.1-sol`; the test did not select another model.

The container mounted only the native auth file read-only and the test/source
files read-only. It used a temporary Codex home and synthetic workspace in a
container tmpfs. It had no ATI trading connection or configured trading MCP.
Temporary native auth/session data was removed on exit. No auth content, raw
native frames, user history or account identifiers were logged.

`tools/native_codex_session_poc.py` completed these real checks:

| Check | Result |
| --- | --- |
| Start a persistent native thread | Passed |
| Recall a synthetic token in a subsequent turn | Passed |
| Native shell read with started/completed events and actual exit code | Passed |
| Native approval request/reply (one exact synthetic file read) | Passed |
| Native `request_user_input` and answer correlation | Passed |
| Interrupt a running turn while its tool is pending | Passed |
| Restart App Server and resume the same native thread ID | Passed |
| Recall original context after process restart | Passed |

Native thread: `01a1cd64-be11-7912-8730-21494663ca99`.
Native turns, in order:

- `01a1cd64-d163-7d90-a1ac-d5a89b9bc799`
- `01a1cd65-392e-73f0-82a8-c88aef5bc6bb`
- `01a1cd65-455f-7032-a44c-875def25d0fb`
- `01a1cd65-70a4-7992-af36-51b056986213`
- `01a1cd65-8cd9-7d51-953f-b48f91c2ed14` (interrupted)
- `01a1cd65-99ed-7570-9168-4a8770b8ca6a` (after restart)

The test opts into the native experimental API for collaboration mode and user
input. `CodexSessionClient.start(experimental=True)` declares this capability;
normal inference and stable transport tests retain their previous default.
Parameter contracts were checked using this exact CLI's offline
`app-server generate-json-schema --experimental` output, and the official
[App Server documentation](https://learn.chatgpt.com/docs/app-server).

This verifies a newly created container-owned native thread and its supported
resume path. It does not verify attachment to an existing desktop chat,
Claude authentication, reverse WSS, the backend/Copilot mapping, every installed
plugin, attachments, or a native scheduler. Those capabilities must not be
advertised based only on this process-level result. The transport continues to
reject direct shell-command RPC outside a native turn.

The smoke test is opt-in (`ATI_NATIVE_CODEX_POC=1`) and container-only. It must not
be included in default unit tests or run with a trading workspace mounted.

## Durable runtime verification (2026-11-12)

`tools/native_agent_runtime_poc.py` repeats the native tests through
`NativeSessionRuntime` and its SQLite protocol journal, using the packaged
client inside `ati-local-agent:codex-arm64-54c6dcf93b2e1ca5` (client source
`6a694dc77650`). All eight checks passed with Codex CLI 0.160.0 and the
server-returned model `gpt-6.1-sol`: first/multiple turns, native shell result,
exact once approval, native structured user input in plan mode, interruption,
same native ID and preserved context after restarting the runtime process.
The approval fixture explicitly selects native `untrusted`/`read-only` policy
for its synthetic file; the installed session default remains `on-request`
and a container-owned writable workspace.

Actual native session: `01a1cdac-3e1d-74a2-a442-2a513f52fd38`.
Actual turn IDs:

- `01a1cdac-46e9-7543-9aa0-a178b8a62b61`
- `01a1cdac-6495-7fe1-8ded-0b6065bd39d3`
- `01a1cdac-6eef-7de1-b8b7-42826d46b52a`
- `01a1cdac-9998-7bf0-a6f8-010340c50170`
- `01a1cdac-b11a-7fe1-b213-98fd6bcc7945` (interrupted)
- `01a1cdac-be44-7e12-854f-cc759cca6005` (after restart)

The core backend additionally passed actual MariaDB + Unix socket and TLS
WebSocket integration tests against a synthetic native peer. The WSS test
keeps the same native session/turn, replays an offline tail, and proves one
native turn invocation after reconnect. These transport tests do not claim
an authenticated Claude run, production Cloud binding/signing deployment,
existing desktop chat attachment, or a native durable scheduler.
