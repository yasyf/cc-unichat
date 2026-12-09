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
