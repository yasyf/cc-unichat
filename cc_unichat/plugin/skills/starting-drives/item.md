# Definition reference

A definition is one JSON file. Unknown fields are refused at every level.

## Contents

- File, item and kind fields
- What an item becomes
- How a check runs
- Commands and their output
- Revising a running drive
- Stopping
- What `check` refuses

## File

| Field | Holds |
|---|---|
| `deliverable` | Required. What exists when the drive is done |
| `items` | Required, at least one. The starting graph |
| `kinds` | Name to kind fields. Kinds belong to this drive; another drive defines its own |
| `limits` | `workers` and `jobs`, each at least 1. A limit only lowers the configured cap. Verifiers count as workers and checks as jobs |

## Item

| Field | Holds |
|---|---|
| `id` | Required. A short name of letters, digits, `_` and `-`, unique in the drive |
| `brief` | Required. What this one worker is to do, written for a reader with no other context; put shared instructions in the kind's `work` |
| `kind` | A name from `kinds`; the item takes every field of the kind |
| `after` | Ids of items this one cannot be correct without; a decision in the same lane can be named by its `dec-N` id, and an earlier task there by the id of its last check or review, such as `task-7.ra.review`. It waits until each has passed its checks and review |
| `priority` | An integer, default 0; higher runs first among ready peers, with graph depth breaking ties; cannot replace an edge |
| `advances` | Which part of the deliverable the item advances. Shown to the coordinator and as the item's dashboard heading |
| `pick` | Which decision the item's result can change. Shown beside `advances` |
| `group` | A label. The dashboard treats a later task with the same group as the replacement for a failed one |
| `needs` | Extra keys stored on the task. `eta` is a number, the time the result is expected in Unix seconds. Keys the runtime owns are refused |
| any kind field | Overrides the kind for this item. A list replaces the kind's whole list |

## Kind fields

| Field | Holds |
|---|---|
| `worker` | Required on the kind or the item. `design` (`xhigh`, read-only) for any item proposing an approach, schema, API, storage, behavior placement or comparing designs even if it also traces code, `research` (`medium`) for plain fact-finding, `find` for a lookup, `review` to challenge a result, `builder` to own a change until it is ready, `implement` for one code change on a remote machine in `repo`, `rote` for a mechanical task such as opening a pull request, `operator` for work that needs the owner's machine identity, or `job` for a command with no agent |
| `repo` | `owner/name`. The repository the worker and its checks run in. A worker on this machine also has every other configured clone checked out beside it; a worker or reviewer on a box has this one only |
| `effort` | `high` or `xhigh`; overrides the role default for every agent worker, and an item overrides its kind. A `job` takes none |
| `model` | Overrides the role default model for an agent worker (alias, `provider/model`, or `pi:model`), and an item overrides its kind. A `job` takes none |
| `work` | Shared work text delivered alongside each item's `brief` and shown to its reviewer; amendable via `drive revise` like `criteria` |
| `criteria` | A list of `{"text", "check"?}`. With `check`, the named check grades it. Without, the reviewer judges it |
| `checks` | A list of `{"id", "command", "host"?}`. `host` is `box` (the default) or `local` |
| `verify` | `true`, or the role that reviews. `false` is refused, so omit the field. Any criterion without a check starts a `review` worker on its own, so `verify` is needed only to review an item whose criteria are all checked or to pick another role. The reviewer runs where its role runs, so a result whose evidence exists only on this machine, such as a local worker's screenshots, names a role that runs here, such as `operator` |
| `max_rework` | How many times a failed item returns to its worker: 0 to 5, default 2 |
| `block_successors` | `false` lets later items proceed once rework is used up, carrying the failure as advice. By default, they stay blocked |
| `teardown` | The id of the item that removes what this one starts outside ccu. Code adds the edge, so the teardown item needs no `after`, and it runs whether this item passes or fails. It starts after this item's last pass or rejection and does not wait for items that use what this one started, unless its own `after` names them. Its command is given no item id, so write the tag it removes into the command |
| `command`, `host`, `ref` | For a `job` worker only: the command, where it runs, and the branch or commit it checks out. `ref` is taken as written, so a job that runs at another item's commit is added by the coordinator once that item's result names the commit |

## What an item becomes

Starting a drive turns item `x` into task `task-N.x`, one `task-N.x.check.<id>` per check in the order written, and `task-N.x.review` when it has a reviewer, where `N` is the drive's sequence number. Each waits on the one before, and an item named in another's `after` is finished when the last of them passes.

A worker is given its item's brief, its kind's `work`, criteria and check commands, the lane's brief, and the whole result of each item named in its `after`; a decision there gives the answer and the option picked. Results further upstream are not passed on, so name in `after` every item whose result the work reads.

A failed check or a reviewer's objection sends the item back to its worker with the failure, and its checks and review run again on the new result. When `max_rework` is used up the item is rejected and what comes after it stays blocked; everything else keeps running. A `job` item is graded by its own exit status and is not reworked, so end its command with whatever proves the output. A worker cannot end an item as not needed: every result goes to its checks and review, and the items after it run on it. An item whose need turns on a result, such as a card for research that may recommend nothing, stays out of the definition for the coordinator to add.

The reviewer's brief lists only the criteria that have no check. It sees the item's complete brief, its applicable shared `work`, the result and the check outcomes, works in the item's `repo` at the worker's commit, can search the web, and ends with a pass or fail verdict and its reasons. It is not given the results the item was built from; `ccu show task-N.<item>` prints them.

Among ready peers, explicit `priority` wins and graph depth breaks ties: at the same priority, a finished item's check or review, or an item whose dependencies just passed, starts ahead of an untouched first-generation item. `priority` cannot replace an `after` edge.

## How a check runs

A check is a job. Its `command` runs under `bash -lc` and its exit status is the grade. A worker that needs a measurement mid-item schedules its own with `ccu job ASK --yield -- COMMAND`: its run ends, the slot goes to other work, and the same worker is resumed with the job's output. The job runs in the worker's `repo` unless `--repo` and `--ref` name another. `ASK` is `subject.ask` in the worker's prompt. Whether the job exits zero or non-zero, the worker is resumed with its outcome and output. Say so in the kind's work when its items may need one.

- Code hands the check its item's result as a file; `$CCU_RESULT` holds the path. A `design` or `research` worker's result is the text of its final reply, so the brief asks for the artifact as the whole result. Only a check is given it: a `job` item and a teardown read nothing from ccu.
- When the worker ran in a checkout, on this machine or on a box, the check's tree is the item's `repo` at the commit that checkout ended on; code pushes that commit when the worker did not. An `implement` worker runs on a remote box, pushes its branch to `origin`, and opens no pull request; a `rote` item after it opens one.
- On `box`, the default, the command runs on a fresh machine with the `repo` fetched one commit deep, so a check that reads history runs `local`. On `local` it runs on the daemon's machine in the daemon user's login shell, which suits a check that only reads the result; with a `repo` it runs inside that checkout, so it reads the repository from its working directory and never clones it, and with no `repo` it runs outside any checkout. A `local` job or check with a `repo` needs that repository configured as a local clone, and `check` refuses the definition otherwise.
- A check that finds what to grade in the result, such as the files it names, fails on any name it cannot resolve instead of passing on those it can: one that matched only absolute paths passed a result naming sixty screenshots by relative path as "0 images". Ask the brief for absolute paths and refuse the rest.
- The last 32,000 characters of output go back to the worker as the failure, so print what is wrong.

## Commands and their output

`TARGET` is a lane ccu holds, or an open ask with no drive yet. `DEFINITION` and `SPEC` are a JSON file path, or `-` for standard input. The commands need the daemon running. From inside a ccu run only the lane's coordinator may start a drive on its lane.

```console
$ ccu lane lane-pass --ledger "lane for drive check"
{"seq": 5}
$ ccu drive check lane-pass examples/research.json
ok: 5 items, first-generation width 4, worker limit 10
$ ccu drive start lane-decision examples/decision.json
{"seq": 12, "ask": "ask-12", "tasks": {"q-storage": "task-12.q-storage", "q-cache": "task-12.q-cache", "exp-cache": "task-12.exp-cache", "exp-cache-teardown": "task-12.exp-cache-teardown", "card-storage": "task-12.card-storage", "card-cache": "task-12.card-cache", "fit-state": "task-12.fit-state"}}
$ ccu drive stop lane-decision "decision capture finished"
{"seq": 13, "unfinished_teardown": ["exp-cache-teardown"]}
```

- `ccu lane LANE --ledger LINE` or `--brief TEXT` makes the lane if ccu does not hold it, and starts nothing.
- `check` is a dry run of `start` against the daemon's live state. The worker limit it prints is this machine's cap, lowered by `limits.workers`.
- `start` dispatches the first generation and prints the ask and each item's task id. `revise` prints the same map. It wakes no one: the coordinator first runs when an item finishes with nothing after it or is rejected, and a worker's `ccu tell` is held until then.
- A lane keeps the brief it has. On a lane whose coordinator has already run, `ccu lane LANE --brief TEXT --fresh` makes its next wake read the new one.
- `ccu show ask-12 --list` lists every task of the drive with its state, and `ccu show task-12.card-cache` prints one as JSON, including `runs` and `blocked_by`.
- `start` and `revise` take `--ledger LINE` to record why on the lane.

A target refusal looks like one of these:

```text
Error: lane-nope names nothing ccu holds: name an ask, decision, post, task or lane by its id, as ccu show lists them
- [lane-drive] (duplicate): lane-drive already has an active drive (ask-6); use ccu drive revise
- [lane-drive] (permission): lane-drive is stopped: throwaway capture finished
```

A lane with an active drive refuses `check` as well as `start`, so check a definition against a lane that has none.

## Revising a running drive

`ccu drive revise TARGET SPEC` applies a partial change. There is no dry run; a revision is validated by applying it.

```json
{
  "items": [
    {"id": "stamina", "kind": "report", "brief": "Report how stamina handles retries"},
    {"id": "table", "after": ["tenacity", "backoff", "stamina"]},
    {"id": "backoff", "priority": 9}
  ],
  "kinds": {
    "report": {"criteria": [
      {"text": "Each property has its own '## <property>' section", "check": "sections"},
      {"text": "Each answer follows from the code it cites"},
      {"text": "Each cited line says what the report claims it says"}
    ]}
  }
}
```

| Key | Does |
|---|---|
| `items` | An unknown id adds an item. A known id patches it: only the fields named change, and `null` clears one |
| `kinds` | Patches a kind's fields, or adds a kind. A list such as `criteria` replaces the old list, so resend the entries you keep. `null` removes a kind no item uses |
| `drop` | Ids of unstarted items to remove. The teardown of an item that stays cannot be dropped |
| `limits` | Patches the limits; `null` clears them |
| `deliverable` | Replaces it |

This adds `stamina`, makes the unstarted `table` wait for it, raises `backoff`, and holds every report to a third criterion.

An item is started once a run for it has been dispatched. First-generation items within the worker limit are started the moment the drive starts.

- A started item takes new `work`, `criteria`, `checks`, `verify` and `priority`, directly or through its kind. Its checks and review reopen and run against the new definition, finished items included, so a check has to give the same answer after its item's change has landed: compare against the change's own base, never the tip of the default branch.
- A started item refuses a change to its `brief`, `worker`, `after` or any other field, and cannot be dropped. Add a new item for the changed work.
- A change that would reopen an item is refused while an item after it is running.
- A new item placed after an item that already failed is refused, since it would never run. Add the fix with no edge to the failed item, and point the unstarted items that waited on the failed one at the fix by replacing their `after`.

```text
Error: drive preflight failed:
- [reduce] (started): started item 'reduce' cannot edit brief
- [reduce] (started): cannot drop started item 'reduce'
```

A refusal names each item it refuses and why. Fix those entries and send the revision again; repeating an entry that already applied is accepted.

An item that rests on a human's answer is added once the card exists, with `"after": ["<draft item>", "dec-N"]`. A decision id that does not exist yet is refused as an unknown dependency, which is why such items stay out of the starting definition. An option picked or an answer written on the card passes the decision; a reply in its thread opens a new ask and leaves it open.

## Stopping

`ccu drive stop LANE WHY [--owner LANE]` stops the whole lane for good: `start`, `check` and `revise` are refused on it afterwards. Every open task closes as `stopped` and every open card is withdrawn, except teardown items whose owner had started, which still run. The reply's `unfinished_teardown` lists those started owners' teardown items that still have to finish. Stopping therefore suits an abandoned lane; to change course, revise.

## What `check` refuses

`check`, `start` and `revise` print `Error: drive preflight failed:` and one line per problem, `- [<where>] (<code>): <message>`, and exit 1. `<where>` is an item id, `kinds.<name>`, `limits.<name>`, `drive` for the file itself, or the target. A file that is missing or not JSON is a usage error and exits 2.

```text
- [stamina] (schema): Unevaluated properties are not allowed ('depends_on' was unexpected)
- [kinds.comparison] (schema): verify must be true or reviewer role string
- [comparison] (unknown_endpoint): unknown dependency 'tenacty'
- [tenacity] (cycle): cycle 'tenacity'
- [kinds.library-report] (unverified_criteria): unknown check 'link' in criteria
- [backoff] (missing_teardown): teardown 'backoff-cleanup' undefined
```

`duplicate` and `permission` refuse the target, as shown under Commands. `started` and `running` refuse a revision, as shown under Revising.
