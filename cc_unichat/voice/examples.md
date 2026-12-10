# Posts before and after

Each pair is a post that missed and the post that does the job. Take the move, not the topic.

<examples>
<example label="before: an update with every fact, padded">
*The CI cost cut for the uploads repo has merged.* I moved the slow integration suite off every push and onto the merge queue, so it now runs once per merge instead of on each of the roughly 40 pushes a day. Over the last 24 hours that brought the repo's Actions minutes from about 1,900 to about 400, roughly a 79% drop. Nothing else about how tests run changed: unit tests still run on every push, and a failed integration run still blocks the merge as before. Nothing needs you right now. Next I'll make the same change in the billing repo, the next-biggest spender, and report back when it lands.
</example>
<example label="after: the same facts, each said once">
*Uploads CI now costs 79% less; nothing needs you.* Integration tests run once per merge instead of on each of ~40 daily pushes: about 400 Actions minutes a day, down from 1,900. Unit tests and merge blocking are unchanged. Billing, the next-biggest spender, is next.
Reason: every fact survives; the words that only narrated or restated them went.
</example>
</examples>

<examples>
<example label="before: an answer that warms up first">
Good question, I checked. The short answer is yes: the invoice retry fix is live for every customer. It merged at 4:12 PM yesterday and the deploy reached production at 4:40 PM. Since then, over the 18 hours it has been live, failed invoice sends have dropped from about 3% to 0.2%. There is nothing left to do on this, so I'm closing the ask.
</example>
<example label="after: the answer is the first word">
Yes, live for every customer: merged 4:12 PM yesterday, in production at 4:40. Failed invoice sends fell from 3% to 0.2% in the 18 hours since. Nothing is left; the ask is closed.
Reason: the answer leads and every fact stays; the preamble and the narration go.
</example>
</examples>

<examples>
<example label="before: a card that said everything twice">
A story block retelling the title, a table of each option's cost, then each option's cost again as a sentence on its button, and a recommendation that restated the table.
</example>
<example label="after: each fact once">
One line on what changed, one table of what the options differ on, labels alone on the buttons, and one reason for the pick.
Reason: the owner reads a fact once; saying it in two places only doubles the reading.
</example>
</examples>

<examples>
<example label="before: the owner asked for status">
A heading, then four bullets each linking a full PR title ("the uploads page and its progress bar read only the finished parts of an upload, summing their bytes"), then three more headed sections of the same.
</example>
<example label="after: the answer first">
Not live yet. Resumable uploads are built; {https://github.com/acme/app/pull/101|resuming a dropped upload} and three more wait on your Approve, and {https://github.com/acme/app/pull/102|the progress bar} on its test. Removing the old upload path stays held until the switch-over. Next update when the test finishes, about 3 PM.
Reason: the owner asked one thing, so the first words answer it and each PR is named by what it does.
</example>
</examples>

<examples>
<example label="before: a question the owner had already answered">
*Needs your pick: ship the invoices retry fix to every customer now, or prove it on staging first.* (The card was closed, so it had no buttons, and "retry" was never explained.)
</example>
<example label="after: nothing">
Nothing is sent. The owner had already picked staging first, with no rush to ship.
Reason: their answer stands until they change it.
</example>
</examples>

<examples>
<example label="before: a visible failure told with internal ids and tooling mechanics">
*The Approve buttons for the rename did not draw in Slack, so tap Approve on {https://dashboard.example/|the dashboard} instead.* Slack rejects the card because its button id holds the pull request name, `acme/uploads#3`, and Slack refuses ids containing `/` or `#`. This is a bug in our tooling.
</example>
<example label="after: the visible failure and what to do instead">
*The rename card in Slack came without its Approve button, so tap Approve on {https://dashboard.example/|the dashboard}.* Pull request cards keep arriving without buttons in Slack, and that is not fixed yet.
Reason: what the owner sees and what to do instead belong in plain words; ids and tooling mechanics stay out.
</example>
</examples>

<examples>
<example label="before: a decision page that held all the evidence">
Under the card, ten blocks: the question restated, three lines of the owner's own message pasted whole with its typos, an eight-row table of every measure, a second table of where the time went, a model check of rules they never asked about, a paragraph on which code was timed, a six-row table of open items and links to the raw results.
</example>
<example label="after: the story behind the pick">
Under the card: how it works today and what the pick changes, in two sentences; one picture of the difference; the few numbers that separate the options; why the pick wins and what would change it; and one link to the results.
Reason: the page exists so the owner can pick with confidence; evidence that would not move the pick stays in the source, and their words appear only where they settle something.
</example>
</examples>

# Visual posts, decision cards and decision pages

A short drive post that says what changed since the owner last looked, carries its picture into Slack, and links the lane page for the rest:

<example label="drive post with chart">
```json
{"title": "Uploads p99 fell below 2 s after the EU retry fix; nothing needs you", "blocks": [
  {"kind": "text", "text": "EU p99 dropped from 2.6 s to 1.5 s after {https://github.com/acme/app/pull/108|the retry fix} landed at 2:10 PM. Every region now meets your 2 s bound; remaining rollout steps live on {page-lane-uploads|the uploads plan}."},
  {"kind": "visual", "visual": "chart", "source": "{\"mark\": {\"type\": \"line\", \"point\": true}, \"data\": {\"values\": [{\"hour\": \"11 AM\", \"p99_s\": 2.6}, {\"hour\": \"1 PM\", \"p99_s\": 2.5}, {\"hour\": \"3 PM\", \"p99_s\": 1.6}, {\"hour\": \"5 PM\", \"p99_s\": 1.5}]}, \"encoding\": {\"x\": {\"field\": \"hour\", \"type\": \"nominal\", \"sort\": null}, \"y\": {\"field\": \"p99_s\", \"type\": \"quantitative\", \"title\": \"EU p99 (s)\"}}}", "caption": "EU upload p99 across the deploy at 2:10 PM"}
]}
```
</example>

A decision card: the question as its title, one line on what changed, a picture of the difference, one table holding everything the options differ on, and the recommendation with its reason. The buttons carry only the labels, since the table already says what each costs:

<example label="decision card">
```json
{"title": "Where should run logs live once a run ends?", "blocks": [
  {"kind": "text", "text": "Two hosts replaced this week took their run logs with them."},
  {"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  run --> host[(host disk)]\n  run -. once it ends .-> bucket[(bucket)]\n  host -. replaced .-> gone[log lost]", "caption": "Today a log dies with its host; a bucket copy outlives it"},
  {"kind": "table", "columns": ["Option", "Outlives its host", "Opens in", "Cost a month", "New code"], "rows": [["The bucket", "yes", "2 s", "~$4", "~60 lines"], ["Each host's disk", "no", "1 s", "none", "none"], ["Hosted log service", "yes", "1 s", "~$90, one more vendor", "~20 lines"]]},
  {"kind": "options", "options": [{"label": "The bucket"}, {"label": "Each host's disk"}, {"label": "Hosted log service"}], "recommended": "The bucket", "reason": "Every log outlives its host for $4 a month, with nothing new to run."}
]}
```
</example>

The decision page behind that card. The card with its buttons draws at the top; below it, `glance`, an interactive `arch` diagram of today against the pick, `compare` with the recommendation first, `risk` for what could overturn it, the owner's binding words as a one-line quote, and supporting measurements tucked into a fold:

<example label="decision page">
```json
{
  "title": "Where should run logs live once a run ends?",
  "summary": "Copy each finished log to the bucket beside its results: every log outlives its host for about $4 a month, with nothing new to run.",
  "glance": {
    "tone": "warn",
    "status": "Waiting on your pick; two hosts replaced this week took their logs with them.",
    "next": "Pick an option above; the bucket copy is ~60 lines and needs no new service."
  },
  "blocks": [
    {
      "kind": "diagram",
      "title": "Today against the bucket copy",
      "arch": {
        "arch": 1,
        "name": "Run logs",
        "title": "Today a log dies with its host; copying on finish puts it beside results in the bucket",
        "nodes": [
          {"id": "worker", "kind": "worker", "name": "Run worker", "role": "Writes the log during a run"},
          {"id": "disk", "kind": "store", "name": "Host disk", "role": "Holds the live log file", "medium": "disk"},
          {"id": "bucket", "kind": "store", "name": "Results bucket", "role": "Holds finished outputs", "medium": "bucket"},
          {"id": "page", "kind": "app", "name": "Run page", "role": "Opens a finished run's log"}
        ],
        "edges": [
          {"from": "worker", "to": "disk", "label": "streams live log"},
          {"from": "worker", "to": "bucket", "kind": "copy", "label": "copies log on finish"},
          {"from": "page", "to": "bucket", "label": "reads log in 2 s"}
        ],
        "stories": [
          {"id": "today", "label": "Today: host replaced", "tone": "fail", "steps": [
            {"from": "worker", "to": "disk", "say": "Writes log only to host disk"},
            {"from": "disk", "to": "disk", "say": "Host replaced; log is gone", "mark": "risk"}
          ]},
          {"id": "bucket-copy", "label": "With the bucket", "tone": "ok", "steps": [
            {"from": "worker", "to": "disk", "say": "Streams live log as today"},
            {"from": "worker", "to": "bucket", "say": "Copies finished log beside results"},
            {"from": "page", "to": "bucket", "say": "Opens log from bucket in 2 s"}
          ]}
        ]
      }
    },
    {
      "kind": "compare",
      "title": "The three options side by side",
      "options": [
        {
          "title": "The bucket",
          "recommended": true,
          "consequence": "Every log outlives its host for ~$4/month, with nothing new to run.",
          "points": [
            "+ Uses the bucket that already holds finished run outputs",
            "+ About 60 lines of upload and read glue; zero new services or credentials",
            "- Opening a finished log takes ~2 s instead of 1 s"
          ]
        },
        {
          "title": "Each host's disk",
          "consequence": "Nothing to build, but host replacements keep wiping logs.",
          "points": [
            "+ Opens in ~1 s; zero code or monthly spend",
            "- Any spot preemption or host swap loses the run's log"
          ]
        },
        {
          "title": "Hosted log service",
          "consequence": "Adds cross-run search for ~$90/month and a new vendor.",
          "points": [
            "+ Outlives hosts, opens in ~1 s, supports full-text search across runs",
            "- ~$90/month, another vendor contract and credentials to rotate"
          ]
        }
      ]
    },
    {
      "kind": "risk",
      "tone": "warn",
      "title": "What would change this",
      "text": "The bucket does not index log text across runs. If you want search across every run's logs, or if a run crashes before its exit hook can copy the file, the hosted log service wins instead."
    },
    {
      "kind": "text",
      "title": "Your words that bind this",
      "text": "> \"Keep the surface area small; reuse what we already run unless a new vendor pays for itself.\" Your brief."
    },
    {
      "kind": "table",
      "fold": true,
      "title": "How the costs and timings were measured",
      "text": "Full benchmark notes in {https://github.com/acme/app/blob/main/notes/run-logs.md|the run-logs cost note}.",
      "columns": ["Measure", "Value", "Source"],
      "rows": [
        ["Average finished log", "1.8 MB uncompressed (240 KB gzipped)", "Last 30 days of finished runs"],
        ["Bucket storage + reads", "~$4/month at current volume", "Standard object-store pricing on ~420 GB/month"],
        ["Run-page open time", "1.9 s p95 vs 0.9 s from host disk", "50-run replay on staging"]
      ]
    }
  ]
}
```
</example>
