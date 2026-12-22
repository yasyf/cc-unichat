# cc-unichat Development Guide

cc-unichat runs long work for one owner: it hears them in Slack and on a web dashboard, hands work to agents on the local machine and on remote machines, and shows them what waits on them. One daemon appends every input to one SQLite event log, and every post, card and page is drawn from the state folded out of that log. Use the installed `ccu` on PATH for live commands. Reserve `uv run ccu` for checkout development and simulations.

It replaces three earlier versions (Go `lr`, Python `drive`, the lane supervisor). Each grew to 55k–108k lines, lagged, lost work and cost up to $96k a week. The rules below are what those versions taught, and each one names its reason.

## Ground rules

**1. Give agents tools, not scripts.** An agent gets a few tools and these rules and decides the rest: how to do the work, when to split it, what to ask the owner, what to say. Code does only rote work that would waste tokens. The earlier versions answered every defect with a check, lock, sweeper or lane, reached 75 checks and 14,000 words of rules, and got slower and worse with each one.

| Scripted, no model | Jev, one typed question | Agent decides |
|---|---|---|
| intake, reactions, loader line | which ask or lane a message belongs to | how to do the work and when to split it |
| change state from webhooks | is this a status question | whether to ask the owner, and the story for it |
| enqueue an approved, green change | | what to say and when, and whether a second reader's note on a sent post needs a follow-up |
| redraw posts and pages on change | which earlier posts later ones cover | when a page would help, and its content |
| host claim, release, keep-alive | does an updated pull request still carry approval | fixes, reviews, conflict resolution |
| cost accounting | does a defect match a known one | |

Jev is TypeSafe's small classifier (`spawnllm.decide_sync`): fast and nearly free, so it takes the small decisions a model would otherwise be woken for. Each question gets its own context builder that sends only the named fields it needs, never a truncated dump.

**2. Only three rules are code.** They have no exceptions, so a model's judgment adds nothing:
- A change that is not tooling merges only on the owner's approval at a compatible head.
- Nothing reaches Slack except through `ccu say`, `ccu decide` and `ccu page`.
- A spend ceiling stops new runs and asks the owner with a Raise card. That stop is the owner's call, not a defect, and so is a full host cap or full local sessions: the work waits for a free slot.

Every other rule is prose an agent reads and judges. A fourth coded rule needs all of: a failure that was observed, a rule with zero exceptions, a written reason a model cannot make the call, and the owner's yes.

**3. One log, one writer, one model.** Every state change is an event the daemon appends to the log; state is `reduce(state, event)`, a pure function; the folded state and outbox are written beside the log in the same transaction. Because folded state is persisted and startup folds only the tail after its saved `seq`, a reducer fix no longer rewrites history on restart; an unloadable saved state or tail-fold error refuses to start rather than refolding automatically, and a PR that changes a saved field ships a `log.MIGRATE` conversion. `Log(path).replay(rebuild=True)` stays a deliberate operator command that re-derives history from seq 0 under today's rules and may differ from the live state. No side file, second store or cache of state lives anywhere else, in this repo or in a channel. The earlier versions kept about ten stores and 150 side files, and every lost tap and stale card was two of them disagreeing. A project's context directory is the one store beside the log: documents in a target repo's git, written through pull requests and read back from each merged commit as an event. State holds each record's id, kind, status, citations and commit, never a second copy of its text.

**4. Nothing polls, sleeps or locks.** Inputs are pushed and handled on arrival; a wait is an event or a deadline in the timer heap. With one writer there is nothing to lock. A fix that adds a poll, an interval, a sweeper, a lock or a second process is rejected: find the event that should have arrived. Every lag complaint in the earlier versions traced to work waiting for a pass to come round.

**5. A stall cannot be built.** An open subject cannot be constructed without a `Wait`: the event it waits for, a deadline, or a decision of the owner's. A property test walks reachable states and fails on an open subject with nothing to wake it.

**6. Channels draw; they never own.** Slack and the web render the same `Doc` from the same projection, and a post is edited in place when its subject changes. A new channel is one class. A channel that keeps its own copy of state is the second source of truth rule 3 forbids.

**7. Nothing repo-specific in the core.** What a release, a staging test, a dangerous change or a merge queue means comes from the target repo's `.claude/unichat/config.toml` and `plugin.py` subclasses. The package carries generic defaults; `cc_unichat/config.py` layers the target repo's `.claude/unichat/` (its `config.toml` over `profiles.toml`, and its `voice/`, `roles/` and `grammars/` files) and then this machine's `~/.config/unichat/` (secret commands, box count and keys) over them. A target repo's name, path, channel, infrastructure or the owner's quoted words inside `cc_unichat/` is a defect, and CI's denylist job fails on known ones.

**8. The earlier versions are input, never constraint.** Carry rule text, examples and layouts that the owner tuned; never carry a module, a store or a workaround. Before carrying any old setting, find the owner's latest dated word on it: many old settings were patches for a gap this design closes, such as the 10,000-character Jev input cap that stood in for missing context builders.

**9. Every line is a cost, and budgets are the owner's.** The earlier versions reached 55k–108k lines one reasonable fix at a time, so a line of package code here is something the owner pays for on every later change. A change is sized to the defect a real run showed: it starts from what the owner or a user saw go wrong and the run, ask or event where it happened, and it holds what makes that stop. Look first for what the fix lets you delete, and aim to remove as much as you add. The line budget in `tests/test_budget.py` is a tripwire the owner moves; it is not room to fill, and a change that fits under it can still be too large. A case no run has hit, such as a restart at the wrong moment, a late reply or a caller that does not exist yet, is a tallied event recorded with `ccu problem`: it earns code when it recurs in a real run or blocks an ask of the owner's, and until then it gets no branch, no guard and no test. Meta work, improving this system itself, gets at most 15% of a day's spend and never a host a product task waits for. Raising any budget is the owner's decision, never a lane's. In the last version tooling took 49% of spend and 1,729 orders against 606 for product.

**10. Spend is recorded and the cheapest thing that works is used.** No model, then Jev, then Sonnet, then Opus. Every model call is a `Run` with tokens by kind and dollars, rolled up to its task, ask and lane. A speaking role's prompt is a byte-stable cached prefix with per-event data after the cache breakpoint; a change that moves bytes in the prefix needs a reason.

**11. CI grades; simulations run locally.** `uv run pytest` makes no model call and runs in CI on every pushed branch, so a change is tested by pushing it. Nobody reruns the suite, a focused subset or lint on a Mac, a box or a job before or after the push, and a reviewer reads the diff and CI's result instead of making its own pass, because a local run grades the same code on a machine that is not CI's and CI is the one that counts when they disagree. A local run has one use: CI failed and its log does not show why, so run that test to read the error. The amended checkout change (#223) waited on a Linux rerun and a second Mac pass over a test that behaved the same with and without the patch; pushed, CI graded it and it merged within minutes. `uv run ccu sim` replays event timelines against real models and Jev with only the builder's work, GitHub deliveries and the final Slack send stubbed, and it is run locally before every release. The release check is `uv run ccu sim --live` with no path, from a checkout at the commit being released: a named path plays only that path, and the installed `ccu` ships no scenarios. A live proof's card says in its title that it is a test and asks about nothing anyone would act on, never in a real decision's words, since the owner sees every card. This repo-local rule is the one exception to "never run tests locally".

**12. You own the tooling.** cc-slack, cc-remote and this repo are yours to change. A gap in one of them is fixed there, in the same piece of work, never cited as the reason something is late or missing.

**13. What the owner reads is short and whole.** One line for status. A decision tells the story: what happened, why it matters now, each option as it will look once built and what it costs, the recommendation, and the owner's standing words that apply. Never tell them something waits on them without the control to answer it in the same post.

## Repository Structure

```
cc-unichat/
├── cc_unichat/
│   ├── model.py     # Subjects, Wait, Event, Effect, State
│   ├── reduce.py    # reduce(state, event) -> (state, effects); one handler per event kind
│   ├── log.py       # The SQLite event log, persisted folded state and outbox; append is one transaction (`replay(rebuild=True)` re-derives from seq 0)
│   ├── clock.py     # Deadlines read from state
│   ├── daemon.py    # The only writer: appends inputs, runs effects, serves the ccu socket
│   ├── effects.py   # The executor registry: one async function per effect kind, one outcome event each
│   ├── doc.py       # Doc, the one document every channel draws, checked at say and decide; the Channel protocol
│   ├── slack.py     # The Slack channel: Doc to Block Kit, the publish and react executors over the cc-slack CLI
│   ├── prcard.py    # A Change's PR card content, as cc-slack's card render takes it
│   ├── picture.py   # Draws a visual to PNG with site/visuals.js in headless Chrome
│   ├── web.py       # The web channel: the dashboard's projection of State, one SSE stream, writes as events
│   ├── site/        # The dashboard (index.html, app.js, app.css), kinds.js with the drive's own block kinds, visuals.js with its vendored renderers, and package.json pinning cc-ui
│   ├── changes.py   # Change: a PR kept current by GitHub events, its approval, landing and the Repo plugin base
│   ├── webhook.py   # GitHub's signed deliveries, served on the daemon's loop
│   ├── cci.py       # Follows the cci drives a repo's config names: GitHub events and Trunk ejections
│   ├── judge.py     # Jev: one typed question per small decision, each with its own context builder
│   ├── threads.py   # A reply in a known thread joins its ask's lane, a reply under a card answers it or asks about it; a lane the owner names is opened
│   ├── marks.py     # The reaction on the owner's message and the Slack loader line, both following the ask's Wait
│   ├── resurface.py # An open decision's deadline: redrawn at the bottom of its thread once per interval until answered
│   ├── curate.py    # A lane's curation pass: once a burst of posts settles, Jev folds or deletes what later posts cover
│   ├── speak.py     # say: references, the post check, and each speaking role's cached prompt prefix
│   ├── config.py    # The layered settings and prompt files: package < target repo .claude/unichat/ < ~/.config/unichat/
│   ├── voice/       # Generic voice rules, examples, gold-standard post and post checks; a target repo replaces them
│   ├── roles/       # Each role's prompt, generic; a target repo replaces or adds them
│   ├── run.py       # Runs: start, follow, check, stop and release local, Sprite and Cursor (implement) sessions
│   ├── hosts.py     # The host queue, rank caps, local/Sprite predicates and the CursorCloud API client
│   ├── spend.py     # Cost roll-up, the Budget's ceilings per rank and the gate that holds a run over one
│   ├── meta.py      # Defects tallied and clustered by Jev; a recurring or blocking cluster earns meta work
│   ├── pages.py     # Page: a lane's, a decision's or an agent's page, drawn from live state
│   ├── profiles.toml # Session profile per role (implement picks host cursor), token prices, light flags and rank caps
│   ├── intake.py    # cc-slack's subscription: owner messages, edits, deletes, reactions and taps become events
│   ├── sim/         # ccu sim: plays scenario timelines and grades speed, cost and stalls
│   ├── mcp.py       # ccu mcp: the same verbs as MCP tools on stdio; show and log answer within a character budget
│   └── cli.py       # ccu: the agents' tools, thin clients of the socket
├── scenarios/       # Event timelines ccu sim replays; live/ runs only under ccu sim --live
├── tests/           # Unit tests, graded by CI
├── .github/         # CI workflows
├── AGENTS.md        # Rendered by cc-guides from .claude/fragments/AGENTS.md/; edit the fragments
└── README.md        # Project overview
```
