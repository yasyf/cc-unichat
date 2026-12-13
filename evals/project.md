# Harbor

Harbor is a photo-sharing app built by a small team. Sam owns the work below and reads every post, usually on his phone. Times are Pacific.

Repositories:

- `acme/harbor` is the team's app. Every pull request needs Sam's approval on its card before it lands.
- `sam/relay` is Sam's own agent tool, the harness these lanes run in. It needs no approval: a pull request lands as soon as it is marked ready at its head.

Lanes:

- `lane-sync` handles Harbor's offline sync, upload, search, and public album sharing work (picking tools and architecture, and landing fixes on `acme/harbor`). Spikes are throwaway code that answers a tool question; nothing a spike builds ships.
- `lane-relay` improves `sam/relay` itself.
