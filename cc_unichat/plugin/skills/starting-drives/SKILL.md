---
name: starting-drives
description: Designs and starts a ccu drive, a task graph of agent workers in which every item is held to acceptance criteria by commands that code runs and by an independent verifier. Use when opening a body of work with many units on a ccu lane (research, a set of decisions, a migration), when writing or revising a drive definition or a coordinator's brief, when running `ccu drive check`, `start`, `revise` or `stop`, and when a running drive works one item at a time, sits idle behind an open card, or produces work someone has to review by hand.
---

# Starting a drive

A drive is a definition that ccu runs, and three parties act on it. Code starts every item the graph makes ready, up to the worker limit. It runs each finished item's checks, starts its verifier, and returns a failure to the worker that produced it. The coordinator, the lane's LLM, owns the definition once the drive starts: it adds and drops items, reprioritizes, amends a kind's `work` or criteria when results show a gap or show two of them cannot both be met, and decides what reaches the human. You, the session starting the drive, design the definition, write the coordinator's brief and start it. Afterwards you pass the human's words on and leave the work alone.

Structure a drive needs therefore goes in the definition, where code enforces it on every item. The brief carries the goal and leaves the route to the coordinator's judgment.

## The definition

One JSON file. [item.md](item.md) has every field.

```json
{
  "deliverable": "One retry report per library and a table comparing them",
  "kinds": {
    "report": {
      "worker": "research",
      "work": "Read the library's retry code and tests at a pinned commit, run the smallest program showing each property, and return the report as your whole result.",
      "criteria": [
        {"text": "Each property has its own '## <property>' section", "check": "sections"},
        {"text": "Each answer follows from the code it cites"}
      ],
      "checks": [{"id": "sections", "host": "local", "command": "test \"$(grep -c '^## ' \"$CCU_RESULT\")\" -ge 8"}]
    }
  },
  "items": [
    {"id": "tenacity", "kind": "report", "brief": "Report how tenacity handles retries"},
    {"id": "backoff", "kind": "report", "brief": "Report how backoff handles retries"},
    {"id": "table", "worker": "research", "brief": "Compare the libraries from their reports", "after": ["tenacity", "backoff"]}
  ]
}
```

`kinds` holds each kind of item and `items` the starting graph; an item inherits its kind, so `work` is shared alongside each item's `brief`. Here the first criterion is graded by the `sections` command. The second has no check, so code starts a reviewer that judges it from the result. `table` waits for both reports.

## Design principles

**Scout the list first.** Send a reader to enumerate the units from the sources before defining anything. A list the coordinator discovers one unit at a time is worked one unit at a time.

**A kind states the work and what a finished item rests on.** Put shared instructions in the kind's `work` field so every item inherits them alongside its `brief` instead of repeating them across items. Name what one worker produces, which sources are read in full and what is measured; require any test of a prior choice to be built from the page the human answered, exceptions included, naming a variant as a variant rather than as their choice. Give criteria a reader can test against the result so the human can act on it, not "research X and recommend", which gets the easiest defensible answer: results explain what they mean for each affected prior decision and say that changing one comes back as a new question.

**Sort every criterion into a check or the verifier.** A check is a shell command graded by its exit status; it reads the worker's result as a file and, for code, runs at the commit the worker's checkout ended on. The verifier is a second worker that sees the item's brief, its applicable shared `work`, the result and the unchecked criteria, and none of the first worker's reasoning. Use a check wherever a command can decide, because a command costs no agent and its verdict is not an opinion. For rendered results, make visual inspection an explicit unchecked criterion on the kind: direct the verifier to the rendered page so it inspects the page and any pictures at phone and desktop widths, rather than judging from measurements alone. Where the repository has CI, the tests are CI's: a code kind's check waits for CI on the pushed head and takes its result, and nothing runs the suite a second time.

**One result has to be able to meet all of a kind's criteria.** Before you start, take the unit with the most material to fit, such as the one with the most source files, write its result or have a reader write it, and hold that result to every criterion, the verifier's included. No command rehearses a kind, so run each check on it by hand: `CCU_RESULT=<file> bash -lc '<command>'`. A length cap beside "omits nothing", or one-line quotes beside "no quote narrower than its claim", fails each attempt for a new reason, and every round costs a worker and a reviewer. Loosen or drop the criterion that matters less. A check script that passes on fixtures does not show this.

**An edge means "cannot be correct without."** Reading order and importance are `priority`. An edge is wrong when the first generation is narrower than the worker limit while items wait.

**What waits on the human starts without them.** An item that ends in a ruling splits into its research, which needs nothing, and a card draft that comes after the research. The draft is an ordinary item held to its kind: show decision-relevant comparative results up front beside each choice when available, unfavorable as well as favorable, and leave nondecisive evidence on the page; label untested alternatives, and have the recommendation explain where another option won if any did. The coordinator posts the verified draft and then adds what rests on the answer, so leave those items out and name them in the brief. An open card then holds only what has an edge from it.

**Outside resources carry a teardown.** An item that starts a machine or a paid service names the item that removes it; that item is done when the provider's own listing shows the resource gone.

**The brief is a goal.** Give the human's words verbatim, the deliverable and where the sources are. Order lives in the graph. The coordinator applies a sentence such as "finish this one first" to every item for the life of the drive.

**A correction amends the kind.** When the human faults one item, pass the coordinator their words. Put the shared correction in the kind's `work` or add the missing criterion as a check or for the verifier, and code then holds every item of that kind to it, started and finished ones included.

<examples>
<example label="thin kind">
Research item: research the question, list the options, recommend one.
Nothing says what evidence a recommendation needs, so nothing can fail.
</example>
<example label="defined kind">
Research item. Work: read every source line that bears on the question; survey how comparable systems answer it, with links; cost each surviving option from a measurement or a citation; where no number separates two options, run the experiment with `ccu job ASK --yield -- COMMAND`, which frees your slot and resumes you with its output.
Checks: every quote is verbatim in its source; every cited measurement exists.
Verifier: the option set is complete and none is invented; the evidence separates the pick from the runner-up; a reader holding only the result can say what each option costs.
Each line can fail, and each failure says what to fix.
</example>
</examples>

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
