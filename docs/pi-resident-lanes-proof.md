# Live proof of resident `pi` lanes over agent-core

Date: 2026-12-16
Branch: `agent-core-lanes`
Runtime: `@earendil-works/pi-coding-agent` `1.10.0` running `anthropic/claude-haiku-5-5` with thinking `low` and the `pi-cc-channel.ts` extension

## Isolation setup

The proof ran against an isolated `ccu` daemon with its own `XDG_STATE_HOME`, `XDG_CONFIG_HOME`, `AGENT_CORE_SESSIONS_DIR`, Unix domain socket (`ccu.sock`), `log.db`, ephemeral `web.Web` HTTP listener on `127.0.0.1`, `PI_CCI_BIN=/usr/bin/true`, `PI_CC_DISABLE_CCI_CHANNEL=1`, and a `cc-slack` no-op shim on `PATH`. The machine's live `ccu` daemon, `~/.local/state/cc-unichat`, and active sessions were untouched.

Layered profile config (`$XDG_CONFIG_HOME/unichat/config.toml`):

```toml
[role.owner]
model = "pi:haiku"
effort = "low"
host = "local"

[pi]
extensions = ["<path-to-pi-cc-channel.ts>"]
```

## Observed results

### Detached launch, session registry, and mid-run `steer`

Event 1 (`lane.asked` on `lane-proof`) spawned one detached `pi --mode rpc` process (`pid 94141`, `driver: "pi"`) through `ccu`'s `detach` wrapper using a read-write FIFO (`0<>"$fifo"`) to keep stdin open without a supervisor process. The `pi-cc-channel.ts` extension created session `d5263f01-39e9-4b57-bf8f-ac749a37cbbf`, bound its Protocol v1 `deliver_socket`, and wrote `$AGENT_CORE_SESSIONS_DIR/d5263f01-39e9-4b57-bf8f-ac749a37cbbf.json` with `v: 1`, `status: "busy"` during the span, and `"idle"` after settlement.

While `run-1` was mid-tool-call (`tool_execution_start` for `sleep 4 && echo proof-step-1`), an `owner.said` event (`web/steer-1`, carrying code word `MANGO-99`) routed to `lane-proof`. `ccu` emitted `run.steer` (`mode: "steer"`), skipped spawning any `side` fork or second `pi` process, delivered a Protocol v1 `message.deliver` (`deliver_as: "steer"`) over `deliver_socket`, and advanced `run.read` to `1` only after `pi` emitted the consumed `message_end` (`role: "custom"`, `customType: "cc-channel:ccu"`). Inside `run-1`, `pi` completed the bash command, called the real `ccu: say` Model Context Protocol (MCP) tool over the isolated `ccu.sock` for `ask-1`, and finished with `outcome: "ok"`, `usage: "scoped"`, and `$0.003257` spend (`10` input, `509` output, `73,489` cache read, `18,134` cache write, context `30,860`), reporting both `PINEAPPLE-42` and `MANGO-99`.

### Second successive event in the same resident `pi` process

After `lane-proof` returned to idle, Event 2 (`lane.asked`) started `run-24` and delivered the prompt as Protocol v1 `message.deliver` (`deliver_as: "follow_up"`, triggering a new turn while idle) over `deliver_socket` with zero respawn. Both `run-1` and `run-24` ran in `pid 94141` under session `d5263f01-39e9-4b57-bf8f-ac749a37cbbf` with `usage: "scoped"`. `run-24` cost `$0.000770` with `6` input tokens, `122` output tokens, `64,005` cache read tokens, `543` cache write tokens, context `32,321`, and a 99.2% cache read share. It ran `echo proof-step-2` and recalled both `PINEAPPLE-42` and `MANGO-99` from `run-1`.

### `ccu show` and dashboard steps

Running `ccu show lane-proof --json` over the isolated `ccu.sock` returned session `d5263f01-39e9-4b57-bf8f-ac749a37cbbf`. `GET /api/run/run-1/steps` returned three steps: `Bash` (`sleep 4 && echo proof-step-1`, `ok: true`), `ccu: say` (`ask-1`, `ok: true`), and `note` (the final summary text). `GET /api/run/run-24/steps` returned two steps: `Bash` (`echo proof-step-2`, `ok: true`) and `note` (`Bash printed proof-step-2. The two code words from Run 1 were PINEAPPLE-42 and MANGO-99.`).

### Mid-lane `SIGKILL` recovery and preserved crash spend

Event 3 started `run-29` on `pid 94141`. Once `tool_execution_start` (`sleep 6 && echo proof-step-3`) appeared in the resident stream, `SIGKILL` was sent to `pid 94141`. The detached `sh` wrapper appended `ccu.exit` (`code: 137`) to the resident stream. The daemon closed `run-29` as `outcome: "lost"`, kept `lane-proof.session`, preserved `run-29`'s recorded scoped spend (`$0.000430` for `4` input, `83` output, `32,319` cache read, `520` cache write, context `32,843`), and launched recovery `run-32`.

`run-32` launched a fresh detached `pi` (`pid 97311`) with `--session-id d5263f01-39e9-4b57-bf8f-ac749a37cbbf`. It resumed the prior session file automatically at 99.1% cache read (`66,172` read versus `611` write, `$0.000823`, context `33,452`), reran `proof-step-3`, and recalled `PINEAPPLE-42`.

### Daemon-restart reattach

Daemon 1 was shut down cleanly while idle resident `pi` (`pid 97311`) stayed running. Daemon 2 booted on the same `log.db`, recorded `daemon.started`, and received Event 4 (`run-43`). Daemon 2 found `pid 97311` through `$AGENT_CORE_SESSIONS_DIR/d5263f01-39e9-4b57-bf8f-ac749a37cbbf.json` and delivered the prompt over its live `deliver_socket` with zero respawn. `run-43` stayed on `pid 97311` and session `d5263f01-39e9-4b57-bf8f-ac749a37cbbf`, cost `$0.000419` (`33,450` cache read versus `522` write, 98.5% cache read share), and confirmed both `PINEAPPLE-42` and `MANGO-99`.

### Clean `lane.stopped` shutdown

Submitting `lane.stopped` on `lane-proof` stopped `pid 97311` with `SIGTERM`, cleared `lane-proof.session` to `null`, removed the agent-core registry entry and `deliver_socket`, and deleted `ccu`'s per-lane metadata file.
