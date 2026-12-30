# Worked definitions

Three drives of different shape, then the patterns they share. Each definition is a file in `examples/` that passes `ccu drive check`; read the file beside its notes. The repositories and commands in them are illustrative.

## Contents

- A research drive: many questions, each answered by one deep worker
- A decision drive: research feeds cards a human rules on
- A migration drive: many code sites, each changed and proven
- Patterns

## A research drive

[examples/research.json](examples/research.json). The human wants to know how four retry libraries handle eight properties, to choose one.

```console
$ ccu drive check drive-check-scratch examples/research.json
ok: 5 items, first-generation width 4, worker limit 10
```

- **Deliverable.** One report per library and a comparison table whose every cell links to the report section behind it.
- **Scout.** A reader lists the libraries and the properties the human's note asks about. The list becomes the items.
- **Kind `library-report`.** A `research` worker whose shared `work` tells every item to read the library's retry code and tests at a pinned commit, run the smallest program showing each of the eight properties, and return the report as its whole result, so a check can read it. Each item's `brief` names only its library.
  - Check `sections`: the result has a `## ` section per property. Form is a command's job.
  - Check `links`: every citation is a blob link pinned to a commit, and each one resolves.
  - Verifier: each answer follows from its cited code and a recorded run. Only a reader can judge that, so it has no check and code starts a reviewer for it.
- **Kind `comparison`.** Check `table`: one row per library and no empty cell. Verifier: each cell says what its report section says.
- **Items.** Four reports with no edges and one comparison after all four. The first generation is the whole list, so every report starts at once.
- **Human.** Nothing until the table, then one post.
- **Brief.** The human's note verbatim and its path.

All three checks read `$CCU_RESULT` and run `host: local`, since they need no repository.

## A decision drive

[examples/decision.json](examples/decision.json). The human is choosing the design of a new service. Two of the open questions constrain each other, and one needs a measurement.

```console
$ ccu drive check drive-check-scratch examples/decision.json
ok: 7 items, first-generation width 3, worker limit 10
```

- **Deliverable.** A ruling for every open question, each with a record.
- **Scout.** A reader lists the questions the requirements leave open and which answers change which other questions.
- **Kind `design`.** A `design` worker (`xhigh`, read-only) for design options and recommendations, with three criteria about evidence, all for the verifier: sources quoted, each number tied to its measurement, the evidence separating the pick from the runner-up.
- **Kind `bench`.** A `job` in the design repository. `exp-cache` launches a tagged machine and ends by parsing its own output, because a job is graded by its exit status and is not reworked. It names `exp-cache-teardown`, which terminates the machine and exits 0 only when the provider lists none with the tag. The teardown item has no `after`; code adds the edge and runs it even when the experiment fails.
- **Kind `card-draft`.** A worker writes the card from its research. Check `card` runs `ccu check decide` on the result file, so a malformed card returns to its worker before anyone reads it. `ccu check decide` and `ccu check page` test shape only, and a refusal names the fields a block takes: a card with no picture and no recommendation passes, so the kind's own check or criteria say what a card must carry. Verifier: a reader holding only the card can say what each option costs.
- **Kind `fit-check`.** A `review` worker tests the storage and cache picks against each other.
- **Items.** Both questions and the experiment start at once. The fit check comes after both questions. Each card draft comes after its own research and the fit check, and `card-cache` after the experiment too, because a card whose pick conflicts with its sibling is wrong. `advances` and `pick` tell the coordinator what each item is for.
- **Human.** The coordinator posts each verified draft with `ccu decide`.
- **Brief.** The human's order verbatim, the requirements path, and what rests on each answer. When a card posts as `dec-N`, the coordinator adds those items with `"after": ["card-storage", "dec-N"]`.

Research for the last question starts at the same moment as research for the first. Only the cards are ordered.

Check `card` reads `$CCU_RESULT`. The two `bench` commands read nothing from ccu.

## A migration drive

[examples/migration.json](examples/migration.json). Calls to an old client move to a new one, package by package.

```console
$ ccu drive check drive-check-scratch examples/migration.json
ok: 8 items, first-generation width 3, worker limit 10
```

- **Deliverable.** No call to the old client remains and CI is green.
- **Scout.** A reader lists every call site, grouped by package, and which packages import another's new types.
- **Kind `package-change`.** An `implement` worker pushes a branch and ends with its head sha. Check `ci` waits for the repository's CI on that head and takes its result. Verifier: the package the brief names has no old call left, and behavior is unchanged. The package differs per item and a kind's check is one command for all of them, so that criterion goes to the reviewer and the whole-repository search waits for the removal.
- **Kind `open-pr`.** A `rote` worker opens the pull request for one package's branch and reports it. An implement worker opens none, so each package has a `pr-` item after it.
- **Kind `removal`.** Checks `gone` (a search for the old name finds nothing) and `ci`. No item uses it yet.
- **Items.** One per package, with one edge: `pkg-refunds` builds on `pkg-ledger`'s branch. One `pr-` item after each package.
- **Human.** One approval per pull request, each arriving as its package passes.
- **Brief.** The human's order, the migration note's path, and the removal: once the four pull requests merge, the coordinator adds a `removal` item based on main.

Checks `ci` and `gone` rely on running at the worker's pushed head; at the default branch they grade the wrong tree.

## Patterns

- **Research then card.** Split any item that ends in a human decision. The research has no edge and runs at once.
- **Added on the event.** Work that rests on an answer or a merge is added by the coordinator when it happens. Define its kind up front and name it in the brief.
- **Measure to separate.** A research worker with no number that tells two options apart runs it with `ccu job --yield` when a command over existing code yields it. Otherwise its result names the missing number, and the coordinator adds the experiment and the research that follows it. Recommending whichever option happened to be measured is the commonest wrong pick a research drive makes.
- **Result as artifact.** Ask for the artifact as the worker's whole result when a check must read it.
- **Second lens.** Where a pick is costly to reverse, add a `review` item after it that tries to refute the evidence, beside the verifier that reads it as the human will.
- **Fit check.** An item after a cluster of sibling results that tests them against each other and names what must change.
- **Completeness critic.** A late item that asks what the list lacks: a source unread, a question unowned, a claim unverified. What it finds becomes items.
- **Rehearsal in the first generation.** One item of each kind at top priority proves the path from worker to passed result while the rest of the generation runs beside it.
- **Synthesis last.** The one place an item should need everything.
