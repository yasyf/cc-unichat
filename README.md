# cc-unichat

**One event log and one model behind every agent, Slack card and dashboard page.**
`ccu` is a daemon that hears one owner in Slack and on the web, hands the work to agents, and draws everything they see from a single SQLite log.

[![CI](https://img.shields.io/github/actions/workflow/status/yasyf/cc-unichat/test.yml?branch=main&label=ci)](https://github.com/yasyf/cc-unichat/actions/workflows/test.yml)

## Hosts

Each role in `cc_unichat/profiles.toml` picks its host. `local` runs on the local machine (`owner`, `side`, `operator`, `find`, `research`, `review`), and `remote` claims a remote box through `cc-remote` (`builder`, `rote`, `implement`).

Remote boxes refresh their own credentials from a signed grant configured under `[remote]` in `~/.local/state/cc-unichat/config.toml`. Both `credential_url` and `credential_grant` are required before starting any remote run:

```toml
[remote]
command = ["cc-remote"]
flags = ["--config", "~/.config/cc-remote/config.yaml"]
credential_url = "https://creds.example.com"
credential_grant = ["box-grant-sign"]
```

## Renamed repos and merge methods

A change is reported as `owner/repo#number`, but its first read records the pull request's GitHub node id, and every later read asks for that id. A renamed, transferred or archived repo needs no configuration, and a new repo that takes an old name cannot shadow an earlier change. Links and `gh` calls follow the repo the last read found the pull request in. A pull request GitHub no longer serves closes its change.

Per-repo merge methods go in `~/.local/state/cc-unichat/config.toml`, or as `merge` in the repo's `.claude/unichat/config.toml`; the default is `--squash`:

```toml
[merge]
"owner/repo" = "rebase"
```

## Claude Code plugin and capt-hook pack

Install the `ccu` plugin from this repository's marketplace in Claude Code (depends on `captain-hook@captain-hook`):

```text
/plugin marketplace add yasyf/cc-unichat
/plugin install ccu@cc-unichat
```

Installing `ccu@cc-unichat` adds the bundled `capt-hook` pack under `cc_unichat/plugin/capt-hook/` and the `ccu:starting-drives` and `ccu:authoring-decisions` skills under `cc_unichat/plugin/skills/`. Operator and research runs load the same plugin with `--plugin-dir`, and `captain-hook` loads its pack from there. A coordinator's guidance is `cc_unichat/roles/owner.md` alone on every model: it is given no skill, and `voice/rules.md` has it hand a decision's card draft to a `research` worker, which loads `ccu:authoring-decisions`.

The pack has one hook, `run_inbox` (`PostToolUse`): in a `ccu` run (`HOOKS_CCU_RUN` set), it runs `ccu inbox` after each tool call and injects any new mail for the run as context.

## Configuration

Settings and prompt files come in three layers, each over the last:

1. The package: `cc_unichat/profiles.toml` and the generic `voice/` and `roles/` files.
2. The target repo's `.claude/unichat/`: its `config.toml`, and any `voice/`, `roles/`, `grammars/`, `criteria/` and `scenarios/live/` files. ccu reads them with `git show` at the clone's `origin/HEAD`, from the clone `[repos]` in `~/.local/state/cc-unichat/config.toml` names. When `[repos]` lists more than one clone, set `repo = "owner/name"` in the machine layer.
3. This machine's `~/.config/unichat/`, which takes the same files plus settings that belong to one machine and never to a repo:

```toml
repo = "owner/app"

[budget]
zone = "America/New_York"   # the package default is UTC

[hosts]
boxes = 30
box_checkout = "~/app"
box_repo = "owner/app"

[secrets]
SEARCH_KEY = ["security", "find-generic-password", "-s", "search-key", "-w"]
CEREBRAS_API_KEY = ["security", "find-generic-password", "-s", "cerebras", "-w"]
```

ccu runs each `[secrets]` command once, at daemon start, and every run inherits the variable it names. ccu keeps a secret written `NAME = { command = [...], inherit = false }`, and the title key `[title] key_env` (`CEREBRAS_API_KEY`), out of every run's environment, and runs their commands only when it uses them, again when the key it holds is refused. With no title key, titles stay off and the daemon says so once. A repo layer's `[secrets]` is ignored.

At start the daemon logs the layers in use, naming the repo, its clone and its commit. It refuses to start when a layer it was told to read cannot be read, or a setting is malformed, and names the file and key. Other commands, `ccu stop` among them, carry on without the layer.

ccu reads the repo layer once, at start. After the target repo's `.claude/unichat/` changes, fetch its clone (`git -C <clone> fetch`), then restart the daemon.

## Handover and writer lock

`ccu daemon`, `ccu handover <live> <copy>`, and `ccu handover --back <copy> <live>` coordinate through the shared machine-level writer lock (`~/.local/state/cc-unichat/log.lock`, overridable via `CCU_LOG_LOCK`). Returning a copy stages the completed handover stamp (`handover` removed, `handover.gen` incremented) before publishing to the live log in a single atomic backup commit.

**Precondition before takeover:** stop any uncooperative old writers (pre-lock builds that do not acquire the writer lock) and disable their automatic relaunch before running `handover` or starting a replacement daemon, since only lock-aware builds exclude each other.

## Get started

```bash
git clone https://github.com/yasyf/cc-unichat
cd cc-unichat
uv run ccu --help
```

Driving with an agent? Paste this:

```text
Clone https://github.com/yasyf/cc-unichat, read AGENTS.md, and run `uv run ccu --help`.
```

---

Status: scaffold only. The ground rules the code is built under are in [AGENTS.md](AGENTS.md).
