"""One-shot checked aggregation from a repository pattern, DSL or JSON."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import sys
import time

from skills.aggdsl.scripts import check

aggdsl = check._load_aggdsl()
from . import run_agg
from .validate import validate_aggregation_body

PATTERNS = Path(check.__file__).resolve().parents[1] / "patterns"
PLACEHOLDER = re.compile(r"\{\{([A-Z0-9_]+)\}\}")


def render(name: str, bindings: list[str], days: int | None) -> str:
    path = PATTERNS / f"{name}.dsl"
    if not re.fullmatch("[a-z-]+", name) or not path.is_file():
        raise ValueError(f"unknown pattern {name!r}. Use --list")
    # Drop template descriptions so the saved DSL never reports a stale default window.
    text = "\n".join(line for line in path.read_text(encoding="utf-8").splitlines()
                     if not line.lstrip().startswith(("//", "#"))) + "\n"
    required = set(PLACEHOLDER.findall(text))
    values = {}
    for binding in bindings:
        key, sep, value = binding.partition("=")
        if not sep or key not in required or key in values:
            raise ValueError(f"unexpected or duplicate binding {key!r}. Expected: {' '.join(sorted(required)) or 'none'}")
        # IDs occur in DSL, strict JSON and single-quoted funnel objects.
        if key == "APP_ID":
            if not re.fullmatch(r"-?(0|[1-9][0-9]*)", value):
                raise ValueError("APP_ID must be a signed integer")
            text = text.replace('"{{APP_ID}}"', "{{APP_ID}}")
        elif not re.fullmatch(r"[\w.:@+/-]+", value):
            raise ValueError(f"invalid {key}. For unusual IDs use an escaped DSL file")
        values[key] = value
    if missing := required - values.keys():
        raise ValueError("missing: " + " ".join(f"{k}=<id>" for k in sorted(missing)))
    if days is not None:
        if days < 1:
            raise ValueError("--days must be positive")
        text, n = re.subn(r'(?<=first=now\(\) count=-)\d+|(?<="dayCount": -)\d+', str(days), text)
        if name == "daily-trend":
            text, n = re.subn(r'-\d+, "days"\) count=\d+', f'-{days}, "days") count={days}', text)
        if not n:
            raise ValueError("fixed date range. Edit the DSL to change dates")
    return PLACEHOLDER.sub(lambda m: values[m[1]], text)


def preview(response, limit: int) -> dict:
    rows = response.get("results") if isinstance(response, dict) else response
    if not isinstance(rows, list):
        return {"rows": None, "shape": list(response)[:12] if isinstance(response, dict) else type(response).__name__}
    sample = []
    size = 0
    for row in rows[:limit]:
        size += len(json.dumps(row, ensure_ascii=False))
        if size > 3000:
            break
        sample.append(row)
    return {"rows": len(rows), "shown": len(sample), "sample": sample}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("query", nargs="?", help="pattern name, .dsl/.json file or - for stdin")
    parser.add_argument("bindings", nargs="*", help="pattern IDs, e.g. APP_ID=-123")
    parser.add_argument("--list", nargs="?", const="", metavar="TERM", help="find patterns and required IDs")
    parser.add_argument("--source", help="look up a source and typical fields, or 'all'")
    parser.add_argument("--days", type=int, help="override rolling window in a pattern")
    parser.add_argument("--run", metavar="TOPIC", help="send once and save under results/TOPIC (default: offline)")
    parser.add_argument("--preview", type=int, default=5, help="maximum rows shown, capped at 3000 characters")
    args = parser.parse_intermixed_args(argv)
    if args.list is not None:
        found = False
        for path in sorted(PATTERNS.glob("*.dsl")):
            text = path.read_text(encoding="utf-8")
            description = text.splitlines()[0][3:]
            if args.list.casefold() in f"{path.stem} {description}".casefold():
                print(path.stem, *sorted(set(PLACEHOLDER.findall(text))), "-", description)
                found = True
        if not found:
            print("No matching patterns. Use --list for all", file=sys.stderr)
            return 1
        return 0
    if args.source:
        sources = aggdsl.sources
        if args.source == "all":
            print("Window:", *sources.EVENTS)
            print("Snapshot:", *sources.OBJECTS)
            print("Lifetime:", *sources.LIFETIME)
            return 0
        print(sources.describe(args.source))
        return 0 if args.source in sources.SOURCES else 1
    if not args.query or args.preview < 0:
        parser.error("provide a query and a nonnegative preview size")
    if args.run is not None and not re.fullmatch(r"[\w-]+", args.run):
        parser.error("use a new topic with letters, digits, underscores or hyphens")
    try:
        query = args.query
        if query == "-" or query.endswith((".dsl", ".json")):
            if args.bindings or args.days is not None:
                raise ValueError("bindings and --days are for named patterns only")
            text = sys.stdin.read() if query == "-" else Path(query).read_text(encoding="utf-8")
        else:
            text = render(query, args.bindings, args.days)
        dsl = run_agg._detect_format(query, text) == "dsl"
        if dsl:
            body = aggdsl.compile_to_pendo_aggregation(aggdsl.parse(text), now_ms=int(time.time() * 1000))
        else:
            body = json.loads(text)
        validate_aggregation_body(body)
        if not body["request"]["pipeline"]:
            raise ValueError("empty pipeline. Start with a source or a PIPELINE stage")
        if dsl:
            warnings = check.lint(text, aggdsl, body, require_window=True)
        else:
            warnings = aggdsl.sources.lint_pipeline(body["request"]["pipeline"], require_window=True)
            if PLACEHOLDER.search(text):
                warnings.append("unfilled placeholder")
        if warnings:
            print(*warnings, sep="\n", file=sys.stderr)
            return 1
        if not args.run:
            print(text.strip() if dsl else "OK")
            return 0
        connection = run_agg.connection()
        folder = Path("results") / args.run
        folder.mkdir(parents=True, exist_ok=False)
        if dsl:
            (folder / "query.dsl").write_text(text, encoding="utf-8")
        (folder / "body.json").write_text(json.dumps(body, ensure_ascii=False), encoding="utf-8")
        _, response = run_agg._http_post_json(*connection, body)
        (folder / "result.json").write_text(json.dumps(response, ensure_ascii=False), encoding="utf-8")
        print(json.dumps({"dir": str(folder), **preview(response, args.preview)}, ensure_ascii=False, separators=(",", ":")))
        return 0
    except run_agg.PendoRequestError as exc:
        print(f"{exc}: {str(exc.body)[:800]}", file=sys.stderr)
    except FileExistsError:
        print("topic exists. Choose a new --run topic", file=sys.stderr)
    except (OSError, ValueError) as exc:
        hint = next((h for k, h in check._HINTS if k in str(exc)), "")
        print(f"error: {exc} {hint}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
