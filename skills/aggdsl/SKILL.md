---
name: aggdsl
description: >
  Write, fix, or review Pendo aggregation queries in aggDSL (`FROM event([source=...]) | group by ...`,
  `.dsl` files) — feature/page/event usage, visitors/accounts, funnels, retention, PES, session
  replays, frustration, product areas, cohorts. Use for any request that ends in a Pendo aggregation query.
---

# aggDSL

In a repo checkout, generate checked DSL directly with
`python3 -m tools.pendo.query top-pages APP_ID=-123 --days 7` (replace example ID).
Use `--list TERM` for matching patterns and IDs or `--source NAME` for field hints.
Append `--run TOPIC` only to fetch requested results.

For custom DSL or a standalone skill, adapt one pattern. Replace placeholders
with known IDs (numeric appId, including in JSON). Check via
`python3 scripts/check.py query.dsl` or stdin (`-`) relative to this skill.
Fix diagnostics. A clean check confirms compilation and lint only.
Consult [grammar](references/grammar.md) by section for documented syntax or
fields. Never invent sources, IDs, expressions or raw stages.

## Patterns (`patterns/<name>.dsl`)

| Question | Pattern |
|---|---|
| Top features / pages by usage | `top-features`, `top-pages` |
| Grouped feature rows | `raw-feature-events` |
| Trend over time (daily), frustration counts | `daily-trend` |
| Which apps have data | `events-by-app` |
| Unique visitors (one number) | `unique-visitors` |
| Top accounts | `top-accounts` |
| Feature retention | `feature-retention` |
| Funnel / conversion | `funnel-simple` (full report: `funnel-full`) |
| PES / engagement score | `pes`, `pes-segment` |
| Limit to a segment | `segment-filter` |
| Product areas | `product-areas` |
| Cohort: did A, not B (or A and B) | `cohort-a-not-b` |
| Merge inside a spawn branch | `merge-in-branch` |
| Custom track events | `track-events` |
| Guide views / poll responses | `guide-views`, `poll-responses` |
| Session replay list | `replays-list` |
| Error / frustrated / broken sessions | `replays-top-error-sessions`, `replays-frustrated-sessions`, `replays-broken` |
| Watchable replay candidates | `replays-candidates` |
| Frustration by feature/page in sessions | `frustration-by-feature` |
| Events inside one session / session profile | `session-events`, `replay-profile` |
| AI agent prompts | `agent-prompts` |
| Something the DSL can't express | `raw-escape-hatch` |

## Shape

```
FROM event([source=<src>, appId=<id>, blacklist="apply"])
TIMESERIES period=dayRange first=now() count=-30
| filter <expr>
| group by <a,b> fields { x=sum(numEvents), n=count(visitorId) }
| eval { y=<expr> }
| sort -x
| limit 10
```

- Event rows need TIMESERIES. For a historical window use negative count
  from now(), or set last instead of count. Snapshot objects omit TIMESERIES.
- PES and sessionReplays start with PIPELINE then `| pes {...}` or `| sessionReplays {...}`.
- Use `|` normally, `||` inside spawn/fork branches. Merge bodies restart with
  `|` even in a branch. Quote strings with double quotes.
- `count(visitorId)` counts distinct visitors, `count(null)` rows,
  `sum(numEvents)` events. Use strict JSON in `| raw {...}` only for known shapes.
