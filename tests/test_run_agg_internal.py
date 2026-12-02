from __future__ import annotations

import json

import pytest

from tools.pendo import run_agg


class _Resp:
    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def read(self):
        return b'{"results": []}'


BODY = {"response": {"mimeType": "application/json"}, "request": {"pipeline": [{"source": {"events": None}}]}}


def _run(monkeypatch, tmp_path, args, env):
    for k in ("PENDO_API_KEY", "PENDO_INTEGRATION_KEY", "PENDO_SESS_JWT2", "PENDO_INTERNAL_REGION", "PENDO_AGG_URL"):
        monkeypatch.delenv(k, raising=False)
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    monkeypatch.chdir(tmp_path)
    seen = {}

    def fake_urlopen(req, timeout=0):
        seen["url"] = req.full_url
        seen["headers"] = {k.lower(): v for k, v in req.header_items()}
        return _Resp()

    monkeypatch.setattr(run_agg.urllib.request, "urlopen", fake_urlopen)
    f = tmp_path / "b.json"
    f.write_text(json.dumps(BODY))
    rc = run_agg.main([str(f), "--max-attempts", "1", *args])
    return rc, seen


@pytest.mark.parametrize("region,host", [
    ("us", "aggregations-dot-pendo-io.gke.us.pendo.io"),
    ("jp", "aggregations-dot-pendo-jp-prod.gke.jpn.pendo.io"),
])
def test_internal_uses_cookie_and_region_host(monkeypatch, tmp_path, region, host):
    rc, seen = _run(monkeypatch, tmp_path, ["--internal", region], {"PENDO_SESS_JWT2": "abc"})
    assert rc == 0
    assert host in seen["url"]
    assert seen["headers"]["cookie"] == "pendo.sess.jwt2=abc"
    assert "x-pendo-integration-key" not in seen["headers"]


def test_internal_region_from_env(monkeypatch, tmp_path):
    rc, seen = _run(monkeypatch, tmp_path, [], {"PENDO_SESS_JWT2": "abc", "PENDO_INTERNAL_REGION": "jp"})
    assert rc == 0 and "jpn.pendo.io" in seen["url"]


def test_internal_requires_cookie(monkeypatch, tmp_path):
    with pytest.raises(SystemExit):
        _run(monkeypatch, tmp_path, ["--internal", "us"], {"PENDO_API_KEY": "k"})


def test_public_unchanged(monkeypatch, tmp_path):
    rc, seen = _run(monkeypatch, tmp_path, [], {"PENDO_API_KEY": "k"})
    assert rc == 0
    assert seen["url"] == "https://app.pendo.io/api/v1/aggregation"
    assert seen["headers"]["x-pendo-integration-key"] == "k"
