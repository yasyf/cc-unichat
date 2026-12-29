# Changelog

All notable changes to this project are documented here.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Initial scaffolding.
- Unified `cursor` host driver (`CursorCloud` API v1 client) picked by the `implement` role in `profiles.toml`, with Server-Sent Events streaming and `Last-Event-ID` resume, gemini token pricing, warm follow-up with 409 steer retry, cancel on stop, archive on release, and `CURSOR_API_KEY` / `~/.config/cursor/api-key` auth.
- Claude Code marketplace (`.claude-plugin/marketplace.json`) exposing the `ccu@cc-unichat` plugin, and a `capt-hook` pack under `cc_unichat/plugin/capt-hook/` whose `run_inbox` hook injects a run's new `ccu inbox` mail after each tool call. Runs set `HOOKS_CCU` and `HOOKS_CCU_RUN`, since `capt-hookd` forwards only `HOOKS_`-prefixed variables to hooks.
- Every run enables the captain-hook plugin, and a run on this Mac loads only the `cc-notes` hook pack plus, in a role that loads the `ccu` plugin, ccu's own pack (`CAPT_HOOK_PACKS`, from `[session]` `packs`), so a coordinator's `ccu steer`, `ask`, `decide` or `task` shows the owner's closest recorded answers first, without the target repo's guards or capt-hook's builtin nudges.
- Local runs set `HOOKS_CCN_REPOS` to every configured `[repos]` clone, `os.pathsep`-separated, and `HOOKS_CCN_LEDGER_NOTE=off`, so cc-notes' relay hook finds the owner's answers from a run outside any repo, and a run spends no call on cc-notes' SessionStart ledger note.
- `ccu mcp [VERBS]...` serves ccu's verbs as MCP tools on stdio, one tool per verb with its schema read from the click command. `show` and `log` answer as compact text within a `budget` of characters (default 3,000), with `fields` to read named keys at full width: a lane or ask comes back with the live summary's rows that belong to it, a task with its last run's outcome and result. Register it in a Claude Code session with `claude mcp add --scope user ccu -- ccu mcp`; runs call the same verbs through the `ccu` CLI.
- `ccu:starting-drives` skill in the `ccu` plugin: how to design and start a drive definition, with a field reference (`item.md`), three worked definitions that pass `ccu drive check` (`examples.md`, `examples/*.json`) and a fault table for a running drive (`faults.md`).
- `ccu:authoring-decisions` skill in the `ccu` plugin: a decision as a card that opens with a short story and keeps every option, best first, plus a page whose applet lets the owner try each option, the best two or three in view and the rest one tap away, with each action building on the last. `lint.py` checks the rules code can check, `pack.py` inlines the applet, and a synthetic four-option example passes both and is opened at phone and desktop widths in CI. `voice/rules.md` points every role at it.

### Changed
- The coordinator's prompt (`roles/owner.md`) is rewritten for the drive runtime: it designs the graph (kinds, criteria, checks, verifiers, one worker per item, card drafts as items), reshapes it with `ccu drive revise`, and reports what it observed. A coordinator is given no plugin skill on either CLI, and the `ccu:coordinate` and `ccu:research-drive` skills are gone, their still-true parts folded into the prompt. `ccu change` is in its command list, `ccu page` states the document shape its validator demands, and the `ccu drive` commands list every definition field.

### Fixed
- A Cursor run's agent is archived when its run is released, so a rework of that task, such as one after a failed review, starts a fresh agent instead of following up the archived one, which Cursor refuses with HTTP 409 and which ended both of a task's starts `unstarted`.
- An open PR with no event for an hour is re-read hourly for as long as it stays open, and wakes its lane once only when it was reported ready; a PR held with `--hold` while another task rebuilds it no longer wakes the lane, tallies `change.idle` after a second quiet hour, or waits on the owner with nothing shown to the owner.
- A `--hold` binds while the run that set it is live; once that run has ended, its lane's coordinator or the operator lifts it with `--head SHA --ready` at the current tracked head, and stale, missing-head, or unauthorized `--ready` reports are refused instead of mutating or clearing the hold.
- A run whose step exits having written nothing past its head never started: it ends `unstarted` with its follower's last stderr line as the result, releases its box and retries once on a fresh one, instead of ending `lost`, tallying `host.lost`, keeping the box and attaching to a step that never existed. A lost builder's retry now reruns `cc-remote step --id` with its own step id, which follows the step if it started and starts it if it never did, so the retry no longer guesses from the prior stream's offset and drops the `ambiguous` outcome.
- A box release that fails is retried every 2 minutes as before, but counts as a defect (`host.unreleased`) only after three tries in a row fail, so a release that a retry finishes, such as one hit by a TLS timeout to the tailnet API, no longer files a repair task.

[Unreleased]: https://github.com/yasyf/cc-unichat/commits/main
