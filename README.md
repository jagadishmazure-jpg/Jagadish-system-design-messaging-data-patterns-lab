# System Design Expansion Part 11 - Messaging Patterns and Data Patterns

By Aventure Cloud

Queue, pub-sub, priority-with-aging, per-key ordering, claim check, async jobs, event sourcing with snapshots, materialized views, and inverted-index search.

Fictional data only (NorthHarvest). Offline, standard-library-only Python. No API keys, no cloud resources, nothing deployed. Teaching simulation, not production code.

## Run

```bash
PYTHONPATH=src python3 -m messaging_data   # demo (14 steps)
python3 eval_gate.py              # eval gate (bypass + reject cases)
python3 -m pytest -q              # tests
```

## Demo output (real run)

```text
Step 1 load leveling queue depth: 6
Step 2 competing consumers distinct: ['msg-0', 'msg-1'] remaining: 4
Step 3 pub-sub copies delivered: 3
Step 4 priority + aging order: ['password-reset-0', 'password-reset-1', 'newsletter', 'password-reset-2']
Step 5 convoy out-of-order held: []
Step 6 convoy releases in order: ['created', 'closed']
Step 7 claim check message: {'claim_check': 'blob-1', 'bytes': 5000}
Step 8 claim redeem bytes: 5000
Step 9 async accepted: 202 {'job': 'job-1', 'status_url': '/jobs/job-1'}
Step 10 job status: {'name': 'export', 'status': 'done', 'result': 'file-ready'}
Step 11 event-sourced balance: 500 snapshot: (3, 500)
Step 12 balance after first event: 1000
Step 13 materialized view: {'north': 15, 'south': 7}
Step 14 inverted-index search apples: ['d1', 'd2']
```

## Eval gate output (real run)

```text
PASS duplicate delivery applied once
PASS out-of-order per-key message held, not applied early
PASS oversized payload kept out of the queue (claim check)
PASS expired claim check rejected
PASS low priority not starved (aging)
EVAL GATE: PASS
```

## Key ideas

- Messaging: load leveling, competing consumers (one worker per message), pub-sub (copy per subscriber), priority queue + anti-starvation aging, pipes and filters, sequential convoy (order per key), claim check, async request-reply (202), orchestration vs choreography, scheduler-agent-supervisor.
- Data: static content hosting (object storage + CDN), valet key (short-lived signed upload), index table, materialized view, CQRS, event sourcing + snapshots, cache-aside, sharding, inverted-index search.
- At-least-once delivery is normal: consumers must be idempotent.
- Read copies (views, search indexes) are fast and slightly behind; state the staleness you accept.

## Honest limits

- In-memory simulation: no network, database, broker, or deployment.
- Numbers come from the deterministic demo/tests, not benchmarks.
