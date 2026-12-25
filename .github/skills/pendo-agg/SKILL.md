---
name: pendo-agg
description: Run Pendo aggregations from questions, aggDSL or JSON and summarize results. For DSL-only authoring use aggdsl.
---

# Pendo queries

From repo root use Python 3.10+. No install. The runner reads PENDO_API_KEY or
PENDO_INTEGRATION_KEY from the environment or .env. Never display credentials.

Reuse existing results. For a matching question run one command. Substitute
confirmed IDs and a fresh topic. Omit `--run TOPIC` for offline DSL generation/checks.

```sh
python3 -m tools.pendo.query events-by-app --run apps
python3 -m tools.pendo.query top-pages APP_ID=-123 --days 7 --run pages-week
python3 -m tools.pendo.query query.dsl --run custom
```

- Common patterns taking APP_ID alone (30 days unless specified): top-pages,
  top-features (both top 10 by events with names), top-accounts (minutes),
  track-events, daily-trend (full days), unique-visitors (identified, 7 days),
  feature-retention, product-areas (7 days), pes, replays-list, replays-broken,
  replays-top-error-sessions. `--days N` overrides rolling windows.
- For other patterns and required IDs use `--list` (filter with `--list funnel`). For unknown app scope,
  events-by-app gives the ten most active IDs. Clarify ambiguous scope. Never
  assume an example ID or choose the busiest app by default.
- For custom queries use a .dsl/.json path or stdin (`-`). Look up
  `--source all` or `--source featureEvents` for known sources and sample fields.
  Use [aggdsl](../../../skills/aggdsl/SKILL.md) for syntax only as needed.
  Never guess fields, functions or raw stages. JSON gets structure and source
  checks only. DSL also gets expression lint.
- One request per run. Fix specific errors, stop on auth failures or repeated
  permanent errors, back off on transient failures. At most five HTTP attempts total.
- `results/TOPIC/` holds query.dsl (DSL input), body.json and successful result.json.
  Report scope, units, assumptions and artifact paths. Output shows row count
  and a bounded sample (`--preview N`, default 5). Use the saved result for full
  calculations when shown < rows. Zero rows is empty. Null rows means inspect
  the response shape. Neither proves correct scope.

See [optional tools](references/optional-tools.md) for segment lookup, enrichment or charts.
