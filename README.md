# even-terminal-opencode

Run your **opencode sessions (managed by OpenChamber) on Even Realities G2
glasses** through the official Even app Terminal Mode — including R1 ring
tap-to-approve and hold-to-talk voice instructions.

This is an adapter server that speaks even-terminal's `/api` + SSE wire
contract with an "opencode" provider backed by OpenChamber's local HTTP API.
It presents as `claude` on the wire because the Even app filters its session
list to known providers (same trick as `even-terminal-pi`).

Native OpenCode tool events display compact action cards with the tool name and
outcome. Their commands, inputs, patches, file contents, and outputs are not
forwarded. Read-only tools remain hidden in the default quiet mode.

```
Even app ◄─SSE/REST (LAN :3456)─► even-terminal-opencode ─► OpenChamber :57123
                                                                     │
                                                        opencode servers (per project)
Even app ─BLE─► G2 glasses (576×288) + R1 ring
```

## Requirements

- macOS (or Linux) with **OpenChamber** running (desktop app; provides the
  local API on `http://127.0.0.1:57123`)
- Node.js ≥ 23.6 (type-stripping; no build step)
- Even G2 + R1 ring paired through the Even app (iOS/Android)
- Phone and Mac on trusted Wi-Fi for direct LAN access, or Tailscale for remote
  access. LAN uses plain HTTP; use only a trusted local network.

## Run

```bash
npm install
npm start
# options: --port 3456 --token <t> --name <host> --oc http://127.0.0.1:57123
```

It prints a URL + QR like:

```
http://10.10.0.59:3456?token=<token>&defaultProvider=claude
```

Open the Even app → Terminal Mode → scan the QR. Your OpenChamber sessions
appear grouped by recency; open one and it streams live.

### Persistent token and explicit pairing

For a managed process, create a 64-character lowercase-hex token in a file
owned by the current user with mode `0600`, outside tracked project paths. Set
`BRIDGE_TOKEN_FILE=/private/path/to/token` and `BRIDGE_NO_PAIRING=1`; the
bridge validates and reads the file once at startup, refuses competing
`BRIDGE_TOKEN`, and does not print the token or pairing URL. Do not put the
token in command arguments, service configuration, or logs.

Bind only to designated IPv4 addresses with `BRIDGE_BIND_HOSTS`, a comma-
separated list such as `192.168.86.51,100.64.0.10`. Each address gets an HTTP
listener sharing the same provider and upstream event stream; addresses are
never inferred as wildcard fallback in this configured mode. An address that
is not currently assigned is retried briefly while other available configured
addresses may still serve.

Pair in an attended foreground terminal only when physically safe to display
the credential:

```bash
BRIDGE_TOKEN_FILE=/private/path/to/token node src/cli.ts --pair 100.64.0.10 --port 3456
```

`--pair <IPv4>` prints the requested URL and QR and exits without starting the
bridge listener or connecting to OpenChamber. Treat the display as secret;
avoid screen sharing, recording, and untrusted observers. Direct LAN access is
plain HTTP, so its token and session traffic are not encrypted on that link;
use Tailscale when accessing remotely.

### Optional second local OpenCode event feed

When two local OpenCode runtimes share session history but publish live events
separately, set `BRIDGE_SECONDARY_EVENT_CONFIG` to the absolute path of a local
JSON file outside the repository. The file must be a regular file owned by
the account running the bridge, mode `0600`, with `url`, `username`, and
`password` fields. The URL must have the form
`http://127.0.0.1:<port>/api/event`; redirects are refused. Do not use the
Even Terminal token as the OpenCode password or put either secret in startup
arguments, service configuration, or logs. If the OpenCode endpoint or
credentials rotate, update the file securely and restart the bridge.

This adds live events from the second runtime; session history and actions
still use the existing OpenChamber API. The original event feed remains
available if the secondary one is offline.

## What works

- **Session list** across all OpenChamber projects (worktrees + sandboxes),
  with live busy/idle status
- **Live streaming**: assistant text deltas, prompts typed in OpenChamber as
  plain text (up to 4,000 UTF-16 code units; attachments and other metadata are
  not forwarded), tool start/end with summaries, and a final `result` when the turn finishes (driven by OpenChamber's
  `/api/global/event`, with an optional second local event feed). Tool cards are quiet by
  default: read-only tools (reads, greps, todos) are hidden and action tools
  get compact single-line summaries (`npm run build`, `app.ts +12`);
  `--verbose` restores full tool chatter
- **Permission approval**: pending opencode permissions surface as
  `permission_request`; tap the ring to allow, tap-and-hold style options for
  always-allow / deny (mapped to opencode's `once` / `always` / `reject`)
- **Voice / quick replies**: are enqueued on the session through OpenCode's
  V2 `POST /api/session/{id}/prompt` endpoint; the bridge reports success only
  after OpenCode returns the accepted inbox record. This acknowledges enqueueing,
  not that the agent has received or acted on the prompt
- **Interrupt**: stop a running turn from the glasses
- **History**: recent transcript per session

## Architecture

```
src/
  cli.ts          entry: args, banner, QR, wiring
  server.ts       bridge HTTP server (/api + SSE, auth) — even-terminal contract
  provider.ts     opencode provider: sessions, prompt, permissions, questions
  translate.ts    pure mapping: opencode events/REST -> even-terminal messages
  openchamber.ts  OpenChamber REST client (:57123)
  sse.ts          upstream SSE pump with reconnect/backoff, payload unwrap
  throttle.ts     text_delta coalescing (200ms / 2KB flush windows)
  hub.ts          per-session ring buffer (500) + SSE fan-out + heartbeat
  types.ts        even-terminal message + provider types
vendor/
  even-terminal/  MIT-licensed dist of @monsterrg/even-terminal (JSR port of
                  Even's CLI) — kept as the wire-contract reference; not imported
```

### Wire contract notes

The Even app talks to the bridge exactly as it would to Even's official
`even-terminal` server: `GET /api/sessions|info|events|messages|status`,
`POST /api/prompt|permission-response|question-response|interrupt`, with
Bearer/query token auth, SSE replay (`needReplay=true`) and 15s heartbeats.

Message types rendered by the glasses (verified against the vendored
`claude/session.js` contract): `text_delta`, `tool_start`, `tool_end`,
`status`, `permission_request`, `permission_result`, `user_question`,
`question_answer`, `result`, `notification`, `running_stats`, `task_progress`,
`error`, `user_prompt`.

### OpenChamber endpoints used

- `GET /api/session[?directory=]` — sessions (merged across project servers)
- `GET /api/session-activity` — busy/idle map
- `GET /api/session/{id}/message` — transcript/history
- `POST /api/session/{id}/prompt` — enqueue a prompt with `{text}`; the V2
  HTTP 200 inbox record acknowledges enqueueing, not agent receipt or execution
- `GET /api/permission` — pending permission requests
- `POST /api/session/{id}/permission/{requestID}/reply` — `{response: once|always|reject}`
- `POST /api/session/{id}/question/{requestID}/reply|reject`
- `POST /api/session/{id}/form/{formID}/reply` — native single-choice question forms, `{answer:{q0:value}}`
- `POST /api/session/{id}/interrupt`
- `GET /api/global/event` — SSE event stream for all servers

## Performance

- Upstream SSE connections are shared by all clients; fan-out is in-process
- Streaming rides opencode's incremental `message.part.delta` events
  (with `message.part.updated` as fallback), translated in real time
- Leading-edge delta coalescing: first delta of a burst flushes instantly,
  the rest batches (~200 ms / 2 KB windows)
- Permissions and questions are event-driven (`permission.asked`,
  `question.asked`, `*replied`/`*rejected`) — REST snapshots
  (`/api/permission`, `/api/question`) are only a fallback, refreshed on
  every (re)connect and every 30 s
- Live native single-choice question forms are tracked by their issuing event
  runtime and answered only after an exact-origin form reply returns HTTP 204.
  The G2 may require leaving and reopening a session before a live card appears.
- Per-session ring buffers capped at 500 messages; translator state pruned;
  tool outputs in `tool_end` trimmed to 500 chars
- Reconnects use exponential backoff (500 ms → 30 s, ±20 % jitter) and
  resync state immediately on reconnect

## Tests

```bash
npm test        # node --test (translation, mapping, backoff,
                # coalescing, and a full HTTP/SSE round-trip against a stub)
npm run typecheck
```

## Known limitations

- Legacy questions (opencode ask-user) surface via `question.asked` events and
  the `GET /api/question` snapshot; answers go to
  `/api/session/{id}/question/{requestID}/reply`. Live native single-choice
  forms are supported only for the verified `question` form with one `q0`
  enumerated string field. Snapshot recovery for native forms, multiselect,
  custom/free-text choices, and optional notes are not supported. A native card
  not shown live by the G2 may require leaving and reopening the session.
  See [Answering OpenCode questions on the Even G2](docs/g2-question-answering.md)
  for the workaround and physical test results.
- Presenting as provider `claude` is cosmetic; the model shown in the app
  comes from the most recent session's model.
- Direct LAN HTTP is unencrypted; reserve it for trusted Wi-Fi. Tailscale is
  the recommended remote path.

## License

MIT — see [LICENSE](LICENSE). The vendored `vendor/even-terminal/` code is the
MIT-licensed Deno/JSR port of Even Realities' `@evenrealities/even-terminal`
(see `vendor/even-terminal/LICENSE`), kept as the wire-contract reference.

## Credits

- [Even Realities](https://www.evenrealities.com/) for the G2/R1 and the
  even-terminal protocol
- the Deno/JSR port of even-terminal (MIT) whose vendored dist pins the wire
  contract
- the OpenChamber + opencode projects this bridge is built on
