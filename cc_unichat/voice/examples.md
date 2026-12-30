# Posts before and after

Each pair is a post that missed and the same post doing its job, with the words the owner reads in each. Every fact in the first survives in the second: each number, name, time, hedge, link, quoted word of theirs and next step. Take the move, not the topic.

<examples>
<example label="before, 112 words: an update with every fact, padded">
```json
{"title": "The CI cost cut for the uploads repo has merged", "blocks": [
  {"kind": "text", "text": "I moved the slow integration suite off every push and onto the merge queue, so it now runs once per merge instead of on each of the roughly 40 pushes a day. Over the last 24 hours that brought the repo's Actions minutes from about 1,900 to about 400, roughly a 79% drop. Nothing else about how tests run changed: unit tests still run on every push, and a failed integration run still blocks the merge as before. Nothing needs you right now. Next I'll make the same change in the billing repo, the next-biggest spender, and report back when it lands."}
]}
```
</example>
<example label="after, 44 words: the change is a before-and-after table">
```json
{"title": "Uploads CI costs 79% less; nothing needs you", "blocks": [
  {"kind": "table", "columns": ["", "Before", "Now"], "rows": [["Integration tests", "each of ~40 daily pushes", "once per merge"], ["Actions minutes a day", "~1,900", "~400"]]},
  {"kind": "text", "text": "Unit tests and merge blocking are unchanged. Billing, the next-biggest spender, is next; I'll report when it lands."}
]}
```
</example>
</examples>

<examples>
<example label="before, 71 words: an answer that warms up first">
```json
{"title": "Answer on the invoice retry fix", "blocks": [
  {"kind": "text", "text": "Good question, I checked. The short answer is yes: the invoice retry fix is live for every customer. It merged at 4:12 PM yesterday and the deploy reached production at 4:40 PM. Since then, over the 18 hours it has been live, failed invoice sends have dropped from about 3% to 0.2%. There is nothing left to do on this, so I'm closing the ask."}
]}
```
</example>
<example label="after, 36 words: the answer is the title">
```json
{"title": "Yes, the invoice retry fix is live for every customer", "blocks": [
  {"kind": "text", "text": "In production since 4:40 PM yesterday; failed sends fell from 3% to 0.2% in the 18 hours since. Nothing is left, so the ask is closed."}
]}
```
</example>
</examples>

<examples>
<example label="before, 78 words: parts and where each stands, told as sentences">
```json
{"title": "Here is where the resumable uploads work stands", "blocks": [
  {"kind": "text", "text": "*Resuming a dropped upload:* the {https://github.com/acme/app/pull/101|pull request} is built and its tests pass, so it is now waiting on your Approve. *The progress bar:* its {https://github.com/acme/app/pull/102|pull request} is built, but the end-to-end test is still running, and I expect the result at about 3 PM. *Removing the old upload path:* this stays held until the switch-over, as you asked on Monday. I'll post again as soon as the test finishes."}
]}
```
</example>
<example label="after, 45 words: one row per part, cells as fragments">
```json
{"title": "Resumable uploads: one PR waits on your Approve", "blocks": [
  {"kind": "table", "columns": ["Part", "Where it stands"], "rows": [["{https://github.com/acme/app/pull/101|Resume a dropped upload}", "waits on your Approve"], ["{https://github.com/acme/app/pull/102|Progress bar}", "end-to-end test running, result ~3 PM"], ["Remove the old path", "held until the switch-over, as you asked"]]},
  {"kind": "text", "text": "I'll post when the test finishes."}
]}
```
</example>
</examples>

<examples>
<example label="before, 62 words: a flow told in sentences">
```json
{"title": "Run logs no longer die with their host", "blocks": [
  {"kind": "text", "text": "Before this change, the run page read each log straight off the host's disk, so a replaced host took its logs with it. Now, when a run ends, the runner first copies its log to the bucket and only then marks the run finished, and the run page reads the log from the bucket."}
]}
```
</example>
<example label="after, 20 words: the flow is a picture">
```json
{"title": "Run logs no longer die with their host", "blocks": [
  {"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  ends[run ends] --> copy[log copied to bucket] --> done[run marked finished]\n  page[run page] --> bucket[(bucket)]\n  page -. before .-> host[(host disk)]", "caption": "The page now reads each log from the bucket, not the host"}
]}
```
</example>
</examples>

<examples>
<example label="before, 158 words: a card that said everything twice">
```json
{"title": "Should the nightly import move onto the job queue?", "blocks": [
  {"kind": "story", "happened": "The nightly import runs as a cron job on a single host, and this week it missed two nights because that host rebooted while the job was due.", "matters": "If it stays on cron we need a watchdog script to restart it, which is one more thing to run; the job queue would retry on its own."},
  {"kind": "options", "options": [
    {"label": "Job queue", "detail": "Move the import onto the job queue, which retries a failed or missed run on its own.", "cost": "About 80 lines of new code and no new service; not load-tested yet."},
    {"label": "Cron + watchdog", "detail": "Keep cron and add a watchdog that restarts the job after a reboot.", "cost": "About 30 lines, plus a watchdog to run; misses become rare but still possible."}
  ], "recommended": "Job queue", "reason": "I recommend the job queue because it retries on its own and needs no watchdog, so the misses end with nothing new to run."}
]}
```
</example>
<example label="after, 59 words: one line, one table, labels alone">
```json
{"title": "Move the nightly import onto the job queue?", "blocks": [
  {"kind": "text", "text": "The cron import missed two nights this week when its host rebooted."},
  {"kind": "table", "columns": ["Option", "Misses on reboot", "New code", "To run"], "rows": [["Job queue", "none: it retries", "~80 lines, not load-tested", "nothing new"], ["Cron + watchdog", "rare", "~30 lines", "the watchdog"]]},
  {"kind": "options", "options": [{"label": "Job queue"}, {"label": "Cron + watchdog"}], "recommended": "Job queue", "reason": "It ends the misses with nothing new to run."}
]}
```
</example>
</examples>

<examples>
<example label="before: a question the owner had already answered">
*Needs your pick: ship the invoices retry fix to every customer now, or prove it on staging first.*
</example>
<example label="after, 0 words: nothing">
Nothing is sent. The owner had already picked staging first, with no rush to ship; their answer stands until they change it.
</example>
</examples>

<examples>
<example label="before, 45 words: a visible failure told with internal ids and tooling mechanics">
*The Approve buttons for the rename did not draw in Slack, so tap Approve on {https://dashboard.example/|the dashboard} instead.* Slack rejects the card because its button id holds the pull request name, `acme/uploads#3`, and Slack refuses ids containing `/` or `#`. This is a bug in our tooling.
</example>
<example label="after, 26 words: what they see and what to do instead">
*The rename card came without its Approve button, so tap Approve on {https://dashboard.example/|the dashboard}.* Cards keep arriving without buttons in Slack; that is not fixed yet.
</example>
</examples>

<examples>
<example label="before: a decision page that held all the evidence">
Under the card, ten blocks: the question restated, three lines of the owner's own message pasted whole, an eight-row table of every measure, a second table of where the time went, a paragraph on which code was timed, a six-row table of open items and links to the raw results.
</example>
<example label="after: lead with the choice and interactive trial, fold supporting evidence">
Under the card: lead with the choice and an interactive trial applet (or multi-story `arch` diagram) where tapping each option immediately shows its own picture and outcome; what could overturn the pick (`risk`); and supporting comparisons, measurements and quotes folded (`fold: true`) with one link to the raw results.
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

The decision page behind that card. The card with its buttons draws at the top; below it, `glance`, an interactive multi-story `arch` diagram of today against the pick (use a `custom` trial applet whenever options have distinct UI, timing or parameter outcomes to try), `risk` for what could overturn it, and supporting comparison, binding quote and measurements folded (`fold: true`) so evidence never buries the choice:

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
      "fold": true,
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
