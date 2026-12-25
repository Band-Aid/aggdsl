"""Conservative source hints from the project Spec Sheet and skill grammar.

Fields are examples, never an allowlist. The compiler stays schema-agnostic.
"""
from difflib import get_close_matches

_ACTIVITY = "visitorId accountId appId hour day week month quarter numEvents numMinutes properties"
_CLICKS = "rageClickCount errorClickCount deadClickCount uTurnCount"
_OBJECT = "id appId name group.id group.name createdAt"
EVENTS = {
    "events": f"{_ACTIVITY} pageId firstTime lastTime country region recordingId recordingSessionId {_CLICKS}",
    "pageEvents": f"{_ACTIVITY} pageId {_CLICKS}",
    "featureEvents": f"{_ACTIVITY} featureId {_CLICKS}",
    "trackEvents": f"{_ACTIVITY} trackTypeId",
    "singleEvents": "visitorId accountId appId recordingSessionId browserTime properties",
    "guideEvents": "visitorId accountId appId browserTime type guideId guideStepId guideSeenReason language url uiElementText",
    "pollEvents": "visitorId accountId appId browserTime type guideId pollId pollType pollResponse",
    "guidesSeen": "visitorId guideId guideStepId firstSeenAt lastSeenAt seenCount lastState",
    "pollsSeen": "visitorId guideId pollId time pollResponse",
    "emailEvents": "",
    "recordingMetadata": "visitorId accountId appId recordingId recordingSessionId startTime endTime minBrowserTime maxBrowserTime recordingSize recordingRrwebEventCount isBroken isSessionStart",
    "agenticEvents": "visitorId accountId eventId content browserTime",
}
OBJECTS = {
    "pages": _OBJECT, "features": _OBJECT, "trackTypes": _OBJECT,
    "guides": "id appId name createdAt state steps polls",
    "groups": "id name", "visitors": "visitorId metadata.auto.* metadata.custom.*",
    "accounts": "accountId metadata.*", "doNotProcessAccounts": "",
}
LIFETIME = {"guidesSeenEver": "", "pollsSeenEver": ""}
SOURCES = EVENTS | OBJECTS | LIFETIME
PERIODS = ("dayRange", "hourRange", "weekRange", "monthRange", "quarterRange")


def describe(name: str) -> str:
    if name in ("pes", "sessionReplays"):
        return f"{name} is a stage. Use PIPELINE then | {name} {{...}}"
    if name not in SOURCES:
        matches = get_close_matches(name, SOURCES, n=3)
        return f"unknown source {name!r} in repo catalog. Try: {', '.join(matches or SOURCES)}"
    kind = "TIMESERIES" if name in EVENTS else "snapshot" if name in OBJECTS else "lifetime"
    return f"{name} ({kind}): {SOURCES[name] or 'fields undocumented'}"


def _lint_source(src, by_app: bool, require_window: bool) -> list[str]:
    if not isinstance(src, dict) or len(src.keys() - {"timeSeries"}) != 1:
        return ["expected one source plus optional timeSeries"]
    name, = src.keys() - {"timeSeries"}
    if name not in SOURCES:
        return [describe(name)]
    params = src[name]
    out = []
    if not isinstance(params, dict) and params is not None:
        return [f"expected parameters object for {name}"]
    params = params or {}
    needs_app = name in ("recordingMetadata", "agenticEvents", "singleEvents") or (name == "events" and not by_app)
    if needs_app and "appId" not in params:
        out.append(f"set appId=<id> on {name} to scope this source")
    if "appId" in params:
        app = params["appId"]
        ids = app if isinstance(app, list) else [app]
        if any(type(x) is not int and x != "{{APP_ID}}" for x in ids):
            out.append("appId must be an unquoted integer or integer array")
    ts = src.get("timeSeries")
    if ts is None:
        if require_window and name in EVENTS:
            out.append(f"{name} needs a window. Add TIMESERIES period=dayRange first=now() count=-30")
    elif name in OBJECTS:
        out.append(f"remove TIMESERIES from snapshot source {name}")
    elif not isinstance(ts, dict) or ts.get("period") not in PERIODS:
        out.append(f"use period={'|'.join(PERIODS)}")
    elif "first" not in ts or ("count" in ts) == ("last" in ts):
        out.append("timeSeries needs first and exactly one of count or last")
    return out


def lint_pipeline(pipeline: list, path: str = "pipeline", *, require_window: bool = False) -> list[str]:
    """Check compiled stages, including raw sources and nested pipelines."""
    out = []
    by_app = any(
        isinstance(stage, dict) and isinstance(stage.get("group"), dict)
        and isinstance(stage["group"].get("group"), list) and "appId" in stage["group"]["group"]
        for stage in pipeline
    )
    for i, stage in enumerate(pipeline):
        where = f"{path}[{i}]"
        if not isinstance(stage, dict):
            out.append(f"{where}: expected stage object")
            continue
        if "source" in stage:
            for warning in _lint_source(stage["source"], by_app, require_window):
                out.append(f"{where}: {warning}")
        merge = stage.get("merge")
        if isinstance(merge, dict) and isinstance(merge.get("pipeline"), list):
            out.extend(lint_pipeline(merge["pipeline"], where + ".merge", require_window=require_window))
        for key in ("spawn", "fork"):
            branches = stage.get(key)
            if isinstance(branches, list):
                for j, branch in enumerate(branches):
                    if isinstance(branch, list):
                        out.extend(lint_pipeline(branch, f"{where}.{key}[{j}]", require_window=require_window))
    return out
