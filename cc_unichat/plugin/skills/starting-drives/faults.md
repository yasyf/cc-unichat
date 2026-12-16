# When a running drive goes wrong

Each fault below is a gap in the definition. Change the definition with `ccu drive revise`; a steer to the coordinator fixes one turn and the fault returns.

| You see | The cause | Change |
|---|---|---|
| One worker running, many items waiting | An edge records reading order | Remove the edge from the unstarted items. Among ready peers, explicit priority wins and depth breaks ties; priority cannot replace an edge |
| Nothing running while a card is open | Research and card are one item | Add the research as its own item with no edge and leave only the draft behind the card |
| The coordinator writing the drafts | No kind names who produces the artifact | Define the kind and its worker, and add the drafts as items |
| Work that is thin and hard to fault | The kind's criteria describe form | Add criteria for what a finished item's conclusion must rest on |
| You are reading output and sending fixes | A criterion that is neither a check nor the verifier's | Add it to the kind, as a check where a command can decide |
| The same defect on item after item | The fix went to one item | Put the criterion in the kind; finished items are held to it too |
| Every item of a kind fails the same check | The check is wrong: it grades the machine it runs on or a tree the worker never touched | Fix the check's command or host in the kind; the items' checks run again |
| A check passes while the result names files it never opened | The check grades only the names it can resolve and skips the rest | Make it fail on any name it cannot resolve, and ask for absolute paths |
| A reviewer reports it cannot open the files it judges | Its role runs on another machine | Set `verify` to a role that runs where the files are |
| A pick that rests on the only option measured | Nothing requires a number that separates the options | Add that criterion to the kind and an experiment item for the missing measurement |
| The human gets related questions one at a time | No item tests the sibling picks against each other | Add a fit check after the cluster and put the card drafts after it |
| A stopped drive still costs money | The item that started the resource names no teardown | Give it a `teardown`. A started item's `teardown` cannot change, so decide this before the start |
| An item and its replacements keep failing, each round for a new reason | Two of the kind's criteria cannot both be met by one result | Amend the kind: loosen or drop the one that matters less. A replacement item inherits the conflict |
| Items that passed fail again after the kind was amended | The new criterion was written for one item's gap | Put it on that item's `criteria`; the kind takes what every item of it should meet |
| A revision is refused with `(started)` | The change edits a started item's brief, worker or edges | Add a new item for the changed work; a started item takes only criteria, checks, verification and priority |

<examples>
<example label="operating the drive">
The starting session reads each draft and returns a list of fixes.
The fixes recur on the next draft, and the drive moves at one reader's speed.
</example>
<example label="amending the definition">
The starting session sees a draft cite a measurement that does not say what the draft claims. It revises the kind: "each number names its measurement and conditions" joins the criteria, and a check that every cited measurement exists joins the checks.
Every item of the kind is checked again, and the next draft arrives already meeting it.
</example>
</examples>
