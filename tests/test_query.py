import io
import json
from pathlib import Path

import pytest

from tools.pendo import query


@pytest.fixture(autouse=True)
def offline(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(query.run_agg, "connection", lambda: pytest.fail("unexpected credentials lookup"))


@pytest.mark.parametrize("path", sorted(query.PATTERNS.glob("*.dsl")), ids=lambda p: p.stem)
def test_checked_pattern(path, capsys):
    keys = set(query.PLACEHOLDER.findall(path.read_text(encoding="utf-8")))
    bindings = [key + ("=-123" if key == "APP_ID" else "=ID_123") for key in keys]
    days = [] if path.stem == "poll-responses" else ["--days", "13"]
    assert query.main([path.stem, *bindings, *days]) == 0
    text = capsys.readouterr().out
    assert "{{" not in text
    if days:
        assert "13" in text
        assert "count=-30" not in text
    if path.stem == "daily-trend":
        assert '-13, "days") count=13' in text
    if path.stem in {"pes", "pes-segment", "replays-list"}:
        assert '"appId": -123' in text and '"dayCount": -13' in text


@pytest.mark.parametrize(("args", "hint"), [
    (["top-pages"], "APP_ID"),
    (["top-pages", "APP_ID=1,foo=1"], "signed integer"),
    (["top-pages", "APP_ID=-1", "APP_ID=-2"], "duplicate"),
    (["session-events", "APP_ID=-1", 'SESSION_ID=" || true'], "invalid"),
    (["events-by-app", "--days", "0"], "positive"),
    (["poll-responses", "GUIDE_ID=a", "POLL_ID=b", "--days", "7"], "fixed date"),
    (["bogus"], "--list"),
])
def test_invalid_input_before_credentials(args, hint, capsys):
    assert query.main([*args, "--run", "bad"]) == 2
    assert hint in capsys.readouterr().err
    assert not Path("results").exists()


@pytest.mark.parametrize(("text", "hint"), [
    ("FROM event([source=featureEvent])", "featureEvents"),
    ("FROM event([source=sessionReplays])", "PIPELINE"),
    ("FROM event([source=events, appId=-1])", "TIMESERIES"),
    ("FROM event([source=pages])\nTIMESERIES period=dayRange first=now() count=-1", "snapshot"),
    ("FROM event([source=events, appId=-1])\nTIMESERIES period=daily first=now() count=-1", "dayRange"),
    ("PIPELINE\n| group by a fields {\n n=countDistinct(a)\n}", "countDistinct"),
    ('PIPELINE\n| raw {"fork":[[{"source":{"clickEvents":{}}}]]}', "fork[0]"),
    ("FROM event([source=pages, appId=[]])\n| merge fields [id]\nFROM event([source=events])\nendmerge", "appId"),
    ('{"response":{"mimeType":"application/json"},"request":{"pipeline":[{"source":{"pes":{}}}]}}', "stage"),
])
def test_invalid_stdin_before_credentials(text, hint, monkeypatch, capsys):
    monkeypatch.setattr("sys.stdin", io.StringIO(text))
    assert query.main(["-", "--run", "bad"]) == 1
    assert hint in capsys.readouterr().err


def test_run_once_and_save_complete_result(monkeypatch, capsys):
    calls = []
    response = {"results": [{"pageId": str(i)} for i in range(20)]}
    monkeypatch.setattr(query.run_agg, "connection", lambda: ("url", "key", "header"))

    def post(url, key, header, body):
        calls.append(body)
        return 200, response

    monkeypatch.setattr(query.run_agg, "_http_post_json", post)
    args = ["top-pages", "APP_ID=-123", "--run", "pages", "--preview", "2"]
    assert query.main(args) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary == {"dir": str(Path("results/pages")), "rows": 20, "shown": 2, "sample": response["results"][:2]}
    folder = Path(summary["dir"])
    assert json.loads((folder / "result.json").read_text()) == response
    assert "appId=-123" in (folder / "query.dsl").read_text()
    assert query.main(args) == 2
    assert calls == [json.loads((folder / "body.json").read_text())]
    assert isinstance(calls[0]["request"]["pipeline"][0]["source"]["timeSeries"]["first"], int)


def test_preview_distinguishes_empty_unknown_and_large():
    assert query.preview({"results": []}, 5)["rows"] == 0
    assert query.preview({"error": "unexpected"}, 5)["rows"] is None
    assert query.preview([{"long": "x" * 4000}], 5) == {"rows": 1, "shown": 0, "sample": []}


def test_failure_does_not_retry_or_write_result(monkeypatch, capsys):
    calls = []
    monkeypatch.setattr(query.run_agg, "connection", lambda: ("url", "key", "header"))

    def fail(*args):
        calls.append(args)
        raise query.run_agg.PendoRequestError("HTTP 400", status=400, body="bad filter")

    monkeypatch.setattr(query.run_agg, "_http_post_json", fail)
    assert query.main(["events-by-app", "--run", "failed"]) == 2
    assert "bad filter" in capsys.readouterr().err
    assert len(calls) == 1
    assert not Path("results/failed/result.json").exists()


def test_targeted_help(capsys):
    assert query.main(["--list", "funnel"]) == 0
    output = capsys.readouterr().out
    assert "funnel-simple APP_ID FEATURE_ID PAGE_ID" in output
    assert "top-accounts" not in output
    assert query.main(["--source", "pageEvents"]) == 0
    assert "pageId" in capsys.readouterr().out
    assert query.main(["--source", "featureEvent"]) == 1
    assert "featureEvents" in capsys.readouterr().out
