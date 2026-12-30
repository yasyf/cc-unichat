# Designing a drive definition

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

**Route design work to `design`, not `research`.** Any item proposing an approach, schema, API, storage, behavior placement or comparing designs uses `worker: "design"` (effort `xhigh`, read-only), even if it also traces code. Plain fact-finding stays on `worker: "research"` (`medium`).

**Sort every criterion into a check or the verifier.** A check is a shell command graded by its exit status; it reads the worker's result as a file and, for code, runs at the commit the worker's checkout ended on. The verifier is a second worker that sees the item's brief, its applicable shared `work`, the result and the unchecked criteria, and none of the first worker's reasoning. Use a check wherever a command can decide, because a command costs no agent and its verdict is not an opinion. For rendered results, make visual inspection an explicit unchecked criterion on the kind: direct the verifier to the rendered page so it inspects the page and any pictures at phone and desktop widths, rather than judging from measurements alone. Where the repository has CI, the tests are CI's: a code kind's check waits for CI on the pushed head and takes its result, and nothing runs the suite a second time.

**One result has to be able to meet all of a kind's criteria.** Before you start, take the unit with the most material to fit, such as the one with the most source files, write its result or have a reader write it, and hold that result to every criterion, the verifier's included. No command rehearses a kind, so run each check on it by hand: `CCU_RESULT=<file> bash -lc '<command>'`. A length cap beside "omits nothing", or one-line quotes beside "no quote narrower than its claim", fails each attempt for a new reason, and every round costs a worker and a reviewer. Loosen or drop the criterion that matters less. A check script that passes on fixtures does not show this.

**An edge means "cannot be correct without."** Reading order and importance are `priority`. An edge is wrong when the first generation is narrower than the worker limit while items wait.

**What waits on the human starts without them.** An item that ends in a ruling splits into its research, which needs nothing, and a card draft that comes after the research. The draft is an ordinary item held to its kind: show decision-relevant comparative results up front beside each choice when available, unfavorable as well as favorable, and leave nondecisive evidence on the page; label untested alternatives, and have the recommendation explain where another option won if any did. The coordinator posts the verified draft and then adds what rests on the answer, so leave those items out and name them in the brief. An open card then holds only what has an edge from it.

**Outside resources carry a teardown.** An item that starts a machine or a paid service names the item that removes it; that item is done when the provider's own listing shows the resource gone.

**The brief is a goal.** Give the human's words verbatim, the deliverable and where the sources are. Order lives in the graph. The coordinator applies a sentence such as "finish this one first" to every item for the life of the drive.

**A correction starts on one item.** When the human faults an item, pass the coordinator their words. Reopen only the named item; for a broad correction, fix one item and get it accepted before amending the kind's `work` or criteria for the rest.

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
