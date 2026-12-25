# aggdsl

A small DSL that compiles to the JSON body required by the Pendo Aggregation API.

## Checked queries from the repo root

Python 3.10+ works without installation. Start with a pattern or pass a DSL/JSON
file or `-` for stdin. Replace the sample ID with a confirmed one.

```sh
python3 -m tools.pendo.query --list
python3 -m tools.pendo.query --source pageEvents
python3 -m tools.pendo.query top-pages APP_ID=-123 --days 7
python3 -m tools.pendo.query events-by-app --run apps
python3 -m tools.pendo.query query.dsl --run my-query --preview 3
```

Only `--run TOPIC` sends a request. It reads PENDO_API_KEY or PENDO_INTEGRATION_KEY
from the environment or .env, saves DSL (if applicable) and the exact request in
a new `results/TOPIC/`, then saves the full response as result.json on success.
The preview shows up to five rows by default. Use the file for complete analysis.
Source checks use a local catalog from the project spec and grammar. Fields are
hints and may vary by subscription. DSL gets additional expression lint.
The low-level compiler remains permissive for unlisted sources.

## Install (CLI)

From the repo root:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -U pip
python -m pip install -e .
```

After that, you can run:

```bash
aggdsl --help
aggdsl compile query.dsl
```

Alternative (installs as an isolated global CLI):

```bash
pipx install -e .
```

## Status

MVP: supports `FROM event([...])`, `TIMESERIES ...`, plus pipeline stages like `filter`, `identified`, `group`, `sort`, and `limit`.

Also supports translating Pendo Aggregation JSON back into DSL (`decompile`) so you can round-trip PowerBI/exports into something editable.

## Example

Input DSL:

```text
RESPONSE mimeType=text/csv
REQUEST name="NPSResponses"
FROM event([source=pageEvents,pageId="Mal8cGcc-XXqBEJ-c5C1L3frUz8",blacklist="apply"])
TIMESERIES period=dayRange first=1731769200000 count=180
| filter !isNull(parameters.parameter) && parameters.parameter != ""
| group by pageId,parameters.parameter fields { numEvents=sum(numEvents) }
| sort -numEvents
| limit 100

Note: `count` is signed. With `first=now()`, `count=-30` means 30 days before now and `count=30` means 30 days after now.
```

## Claude skill

`skills/aggdsl/` is a Claude skill for writing aggDSL. It is kept small to save tokens: `SKILL.md`
sends the model to one pattern from `patterns/`, and `scripts/check.py` compiles and lints the query
with short messages that say how to fix each problem. `tests/test_skill.py` checks that every pattern
compiles. Run `python skills/build_skill.py` to build `dist/aggdsl.zip` for upload. The build bundles
the current `src/aggdsl` compiler.

## Advanced: spawn and switch

Some real Pendo aggregation pipelines use branching (via `spawn`) and value mapping (via `switch`). `aggdsl` supports both as first-class DSL stages.

Minimal example:

```text
RESPONSE mimeType=application/json
REQUEST name="ExampleSpawnSwitch"
PIPELINE
| spawn
branch
FROM event([source=pollEvents,guideId="ccccc",pollId="xxxxx",blacklist="apply"])
TIMESERIES period=dayRange first=date(2024, 1, 1, 0, 0, 0) last=date(2024, 12, 31, 23, 59, 59)
|| filter pollResponse != ""
|| switch mappedPollResponse from pollResponse { "1"=="promoter", "2"=="passive", "3"=="detractor" }
|| group by mappedPollResponse fields { numEvents=sum(numEvents) }
endbranch
| endspawn
```

Notes:

- `PIPELINE` starts a pipeline without an initial `FROM ...` source stage.
- `branch` / `endbranch` are control lines; both `branch` and `| branch` (same for `endbranch`) are accepted.
- Stages inside a `spawn` branch are prefixed with `||`.
- `switch <outVar> from <field> { "value"=="mapped" , ... }` compiles to Pendo's `switch` stage.
- For constant strings in `eval`/`select`/`unmarshal`, quote the expression: `| eval { resultType="page" }`.
	- Without quotes (`resultType=page`), Pendo treats `page` as a field reference and it may evaluate to `null`.
	- In compiled JSON you will see escaped quotes (e.g. `"page"`) because the JSON contains the expression string.

Merge blocks:

- Merge blocks contain an inner pipeline that uses normal `|` stages.
- For backwards compatibility, the older `>>` prefix is still accepted (treated as `|`).
- `mappings { ... }` is optional; some Pendo exports omit it.

For complete query patterns, browse the [example library](examples/INDEX.md).

For session replay queries and comprehensive enrichment patterns, see [SESSION_REPLAY_EXAMPLES.md](SESSION_REPLAY_EXAMPLES.md).

For advanced pipelines that include stages not yet modeled in the DSL, you can inject a raw JSON stage:

```text
| raw {"switch": {"mapped": {"pollResponse": [{"value": "1", "==": "abc"}]}}}
```

Compile:

```bash
python -m aggdsl compile query.dsl
# or
aggdsl compile query.dsl
```

By default, the CLI emits the common request-object form:

```json
{ "request": { "pipeline": [ /* stages */ ] } }
```

Aggregation requests are emitted in this request-object form (with optional `name`) since Pendo aggregations are sent as `request.pipeline`.

## Examples

The [`examples/`](examples/) directory contains portable queries for event and
feature analysis, funnels, PES, session replays, merges, forks, and product
areas. Its [index](examples/INDEX.md) explains the categories and how to compile
or execute a query. All identifiers in the examples are synthetic placeholders.

## Pendo helper tools

The repository includes standalone helpers under `tools/pendo/`. Networked
helpers read API keys from `PENDO_API_KEY` or `PENDO_INTEGRATION_KEY`; keys are
never passed on the command line.

To enrich aggregation output with feature and page names across every app:

```bash
python -m tools.pendo.run_agg query.dsl \
  | python -m tools.pendo.lookup_names - > enriched-result.json
```

Pass `--app-id <id>` to restrict name matches to one application. Unknown or
deleted entity IDs remain unchanged, and a failed feature lookup does not
prevent page names from being added.

## JSON  DSL (decompile)

You can translate an aggregation JSON body into DSL:

```bash
python -m aggdsl decompile body.json
# or
aggdsl decompile body.json
```

Accepted JSON shapes:

- Full body with `response` + `request`.
- Legacy form: `{"request": [ ...pipeline stages... ]}`.
- Named form: `{"request": {"name": "...", "pipeline": [ ... ]}}`.
- Pipeline-only array: `[ ...pipeline stages... ]`.

Notes:

- Unsupported/unknown stages are emitted as `| raw { ... }` so the output stays semantically equivalent.
- JSON output uses UTF-8 and does not escape Unicode keys (no `\uXXXX` sequences).
