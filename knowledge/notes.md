# Notes - System Design Expansion Part 11 - Messaging Patterns and Data Patterns

By Aventure Cloud

- Messaging: load leveling, competing consumers (one worker per message), pub-sub (copy per subscriber), priority queue + anti-starvation aging, pipes and filters, sequential convoy (order per key), claim check, async request-reply (202), orchestration vs choreography, scheduler-agent-supervisor.
- Data: static content hosting (object storage + CDN), valet key (short-lived signed upload), index table, materialized view, CQRS, event sourcing + snapshots, cache-aside, sharding, inverted-index search.
- At-least-once delivery is normal: consumers must be idempotent.
- Read copies (views, search indexes) are fast and slightly behind; state the staleness you accept.
