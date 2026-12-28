---
name: starting-drives
description: Designs and starts a ccu drive, an agent task graph held to acceptance criteria by checks and an independent verifier. Use when opening multi-unit work on a lane, writing a drive definition or coordinator brief, running `ccu drive` commands, or when a drive runs serially, idles or needs hand review.
---

# Starting a drive

Use when opening a body of work with many units on a ccu lane (research, a set of decisions, a migration), when writing or revising a drive definition or a coordinator's brief, when running `ccu drive check`, `start`, `revise` or `stop`, and when a running drive works one item at a time, sits idle behind an open card, or produces work someone has to review by hand.

A drive is a definition that ccu runs, and three parties act on it. Code starts every item the graph makes ready, up to the worker limit. It runs each finished item's checks, starts its verifier, and returns a failure to the worker that produced it. The coordinator, the lane's LLM, owns the definition once the drive starts: it adds and drops items, reprioritizes, amends a kind's `work` or criteria when results show a gap or show two of them cannot both be met, and decides what reaches the human. You, the session starting the drive, design the definition, write the coordinator's brief and start it. Afterwards you pass the human's words on and leave the work alone.

Structure a drive needs therefore goes in the definition, where code enforces it on every item. The brief carries the goal and leaves the route to the coordinator's judgment.

Before writing or revising a definition, a kind, its criteria or checks, or the brief, read [design.md](design.md): the definition's shape with a worked example, and the design principles that keep every item testable and the graph as wide as the worker limit.

## Commands

```sh
ccu lane LANE --brief "<the human's words, the deliverable, the source paths>"
ccu drive check LANE definition.json    # dry run; changes nothing
ccu drive start LANE definition.json    # compiles and dispatches the first generation
ccu show ASK --list                     # every item's task, checks and review
ccu log --after SEQ --limit 500         # the newest 500 after SEQ (50 without --limit), oldest first
ccu steer LANE "<the human's new words>"
ccu drive revise LANE change.json       # only what changes; applied at once
ccu drive stop LANE "<why>"             # permanent for the lane
```

`check` prints one line, such as `ok: 7 items, first-generation width 3, worker limit 10`, or the list of what it refuses. Fix the definition until it passes, then start; `start` prints the ask id that the later commands use.

To read every event after SEQ that was present at the first request, repeat the command with `--before FIRST` while pages come back full, where FIRST is the first seq the previous page printed. Stop on a short page. Run the original command again for newer events.

Look once after starting. The graph shows every scouted item. Running workers equal the limit unless nothing more is ready. The first finished item shows its checks run and its review started. Where one of these is missing, revise the definition, since a steer to the coordinator fixes only one turn.

A drive that finishes needs no stop. `stop` abandons the lane. It cancels the work, withdraws open cards and runs the teardown of every item that started, and the lane accepts no drive afterwards. The reply's `unfinished_teardown` lists the started owners' teardown items that still have to finish.

## More

- [examples.md](examples.md): a research drive, a decision drive and a migration drive, each with a definition file that passes `ccu drive check`. Read the one nearest your drive before writing a definition.
- [item.md](item.md): every field, how checks and verifiers run, each command's output, what a revision may change, and what `check` refuses.
- [faults.md](faults.md): what a mis-designed drive looks like while running and which part of the definition to change.
