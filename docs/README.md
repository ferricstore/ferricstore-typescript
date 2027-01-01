# Guides

FerricStore keeps work that must not be lost: a payment to take, an e-mail to
send, a film to encode. Your program puts the work in, your workers take it out,
and the server remembers where each piece is, who has it, and what happened.

New here? Read [Quickstart](quickstart.md), then [Concepts](concepts.md).

## Do work

| Guide | When you need it |
| --- | --- |
| [Quickstart](quickstart.md) | Install the package and run a first job in five minutes |
| [Concepts](concepts.md) | What Flow, state, partition, lease and fencing token mean |
| [Queues](queues.md) | One handler does the whole job |
| [Workflows](workflows.md) | A job goes through several steps, perhaps with waiting in between |
| [Check a workflow](check.md) | Find a state without a handler, or work that may be done twice, before you run it |
| [Retries and errors](retries.md) | Something fails: what is tried again, when, and what you should catch |
| [Payloads and values](payloads.md) | What a Flow carries: input, results, named values, large files |
| [Children](children.md) | Split a job into parts that run side by side, then join the results |
| [Signals](signals.md) | A Flow waits for a payment, a person or another system |
| [Schedules](schedules.md) | Work at set times, in place of cron jobs |
| [Limits, budgets, circuits, approvals and effects](governance.md) | Work that costs money or cannot be undone |
| [Push subscriptions](push.md) | The server sends due work to an open connection |

## Look at work

| Guide | When you need it |
| --- | --- |
| [Queries](queries.md) | Find and count Flows: open orders of a customer, failures of today |
| [History, rewind and forks](history.md) | What happened to one Flow, and how to go back or try another way |
| [S3 Flow archive](archive.md) | Keep finished Flows in S3, read, list, restore, and permanently erase them (`ferricstore2 0.2.18+`) |
| [Troubleshooting](troubleshooting.md) | Something is wrong: look it up by what you see |

## Run it

| Guide | When you need it |
| --- | --- |
| [Connections](connections.md) | Native and HTTP, TLS, sign-in, clusters, timeouts, batching, codecs |
| [Security and temporary logins](security.md) | Short-lived worker logins, redaction, and automatic self-renewal |
| [Embedded node](embedded.md) | The server as a part of your program: desktop tools, tests, one machine |
| [Production](production.md) | Shutdown, doing things once, monitoring, sizes |
| [Testing](testing.md) | Test queues and workflows without waiting |

## Other parts

| Guide | When you need it |
| --- | --- |
| [Key-value stores (legacy)](key-value.md) | Compatibility-only key-value helpers (not supported by `ferricstore2`) |
| [Agent frameworks](agent-frameworks.md) | LangGraph.js (`LangGraphFlow` workflow bridge) and legacy persistence adapters |
| [Coming from Temporal](coming-from-temporal.md) | The same ideas under other names, and what is different |
| [Design](design.md) | Why the SDK works the way it does |
| [Developing the SDK](development.md) | Build it, test it, make these pages |

## Reference

Every class, method and option has its own page with an example:

- [the package](https://unpkg.com/@ferricstore/ferricstore/docs/api/modules.html)
- [the entry points for agent frameworks](https://unpkg.com/@ferricstore/ferricstore/docs/agent-api/modules.html)

Your editor shows the same text when you point at a name.

## Server

This SDK targets the Rust **`ferricstore2`** server (`v0.2.17` or newer), which runs either
[embedded inside your program](embedded.md) or [standalone / clustered](quickstart.md#use-a-server).
It provides durable queues, workflows, children, signals, schedules, queries, history, rewind,
forks, named values, push delivery, worker pools, S3 archive, and governance (limits, budgets,
circuits, approvals, effects).
