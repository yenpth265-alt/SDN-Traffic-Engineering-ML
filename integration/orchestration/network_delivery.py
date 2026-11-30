"""Runner's fail-closed Network delivery configuration gate (no HTTP or launch)."""
from urllib.parse import urlsplit


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def url_origin(url, path):
    _require(isinstance(url, str) and url and url == url.strip(), "URL required")
    _require(not any(c.isspace() or c in "<>\\\"'" for c in url), "URL contains invalid characters")
    parts = urlsplit(url)
    _require(parts.scheme in ("http", "https") and parts.hostname and
             parts.username is None and parts.password is None and
             not parts.query and not parts.fragment and parts.path == path,
             "Invalid HTTP(S) URL or endpoint path")
    port = parts.port
    _require(port is None or 1 <= port <= 65535, "Invalid port")
    return parts.scheme, parts.hostname.lower(), port or (443 if parts.scheme == "https" else 80)


def base_origin(url):
    _require(isinstance(url, str), "Base URL required")
    return url_origin(url.rstrip("/"), "")


def check_delivery(mode, data_base_url, release_url=None, telemetry_url=None):
    _require(mode in ("integration", "offline", "dry-run"), "Explicit execution mode required")
    if mode != "integration":
        _require(not release_url and not telemetry_url, "Offline/dry-run forbids delivery URLs")
        return {"mode": mode, "data_delivery_enabled": False, "delivery_verified": False}
    origin = base_origin(data_base_url)
    _require(url_origin(release_url, "/v1/network/demand") == origin and
             url_origin(telemetry_url, "/v1/sdn/links") == origin,
             "Both Network endpoints must use the configured Data origin")
    return {"mode": mode, "data_delivery_enabled": True, "delivery_verified": False}


def prepare_network_delivery(mode, data_base_url, release_url, telemetry_url, env):
    """Return child options/env; caller MUST apply this before any native launch.

    Never serialize the returned environment or log the options with credentials.
    Dry-run cannot produce child options; offline strips DATA_API_KEY.
    """
    check_delivery(mode, data_base_url, release_url, telemetry_url)
    child = dict(env)
    if mode == "dry-run":
        return None
    if mode == "offline":
        child.pop("DATA_API_KEY", None)
        return {"sender": [], "collector": [], "env": child}
    key = child.get("DATA_API_KEY", "")
    _require(isinstance(key, str) and bool(key.strip()) and key == key.strip() and
             not any(c.isspace() for c in key), "DATA_API_KEY missing or invalid")
    return {
        "sender": ["--release-url", release_url],
        "collector": ["--telemetry-url", telemetry_url],
        "env": child,
    }
