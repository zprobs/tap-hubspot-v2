"""Arguments, config, auth and signals."""
import io
import json
import signal
import sys
import threading
import urllib.parse
from unittest.mock import MagicMock, patch

import pytest
import requests
import urllib3

import tap_hubspot_v2
from tap_hubspot_v2.auth import AuthError, InstallAuth
from tap_hubspot_v2.crm_client import CrmAccessError, CrmClient
from tap_hubspot_v2.http_util import TOKEN_URL
from tap_hubspot_v2.sync import Settings

from tests.fakes import CONTACT_PROPERTIES, FakeClock, catalog, response

CONFIG = {"client_id": "a", "client_secret": "b", "refresh_token": "r"}


def write_json(tmp_path, name, value):
    path = tmp_path / name
    path.write_text(json.dumps(value))
    return str(path)


def as_json(value):
    return json.loads(json.dumps(value))


def parse(monkeypatch, *argv):
    monkeypatch.setattr(sys, "argv", ["tap-hubspot-v2", *argv])
    return tap_hubspot_v2.parse_args()


def test_standard_singer_arguments(tmp_path, monkeypatch):
    config = write_json(tmp_path, "config.json", CONFIG)
    state = write_json(tmp_path, "state.json", {"offset": "x"})
    cat = write_json(tmp_path, "catalog.json", catalog("contacts"))
    args = parse(monkeypatch, "--config", config, "--state", state, "--catalog", cat)
    assert (args.config, args.state, args.discover) == (CONFIG, {"offset": "x"}, False)
    assert tap_hubspot_v2.selected_catalog(args) == as_json(catalog("contacts"))
    assert parse(monkeypatch, "-c", config, "--discover").discover is True
    assert tap_hubspot_v2.selected_catalog(parse(monkeypatch, "-c", config, "-p", cat)) == as_json(
        catalog("contacts"))
    assert parse(monkeypatch, "-c", config).state == {}


def test_continuous_is_config_only(tmp_path, monkeypatch):
    with pytest.raises(SystemExit):
        parse(monkeypatch, "-c", write_json(tmp_path, "config.json", CONFIG), "--continuous")


@pytest.mark.parametrize("config", [{"client_id": "a", "client_secret": "b"},
                                    {"client_id": "a", "client_secret": "b", "refresh_token": ""}])
def test_config_requires_the_oauth_app_and_refresh_token(tmp_path, monkeypatch, config):
    with pytest.raises(Exception, match="refresh_token"):
        parse(monkeypatch, "-c", write_json(tmp_path, "config.json", config))


def test_sync_without_a_catalog_fails_before_any_request(tmp_path, monkeypatch):
    args = parse(monkeypatch, "-c", write_json(tmp_path, "config.json", CONFIG))
    with patch.object(InstallAuth, "portal_id") as portal_id:
        with pytest.raises(ValueError, match="--discover"):
            tap_hubspot_v2.run(args)
    portal_id.assert_not_called()


class RoutedAdapter(requests.adapters.BaseAdapter):
    """Answers a real requests.Session by URL path; anything else is a 404."""

    def __init__(self, routes):
        super().__init__()
        self.routes = routes

    def send(self, request, **kwargs):  # pylint: disable=arguments-differ
        status, body = self.routes.get(urllib.parse.urlsplit(request.url).path, (404, {}))
        raw = urllib3.HTTPResponse(body=io.BytesIO(json.dumps(body).encode()), status=status,
                                   preload_content=False)
        return requests.adapters.HTTPAdapter().build_response(request, raw)

    def close(self):
        pass


def test_discover_writes_only_the_catalog_to_stdout(tmp_path, monkeypatch, capsys):
    routes = {"/crm/v3/properties/{}".format(type_id): (200, {"results": CONTACT_PROPERTIES})
              for _, type_id in tap_hubspot_v2.discovery.STANDARD_OBJECTS}
    routes["/crm/v3/schemas"] = (200, {"results": []})
    routes[urllib.parse.urlsplit(TOKEN_URL).path] = (200, {"access_token": "t", "expires_in": 1800, "hub_id": 1})
    session = requests.Session()
    session.mount("https://", RoutedAdapter(routes))
    args = parse(monkeypatch, "-c", write_json(tmp_path, "config.json", CONFIG), "--discover")
    with patch("requests.Session", return_value=session):
        tap_hubspot_v2.run(args)
    captured = capsys.readouterr()
    discovered = json.loads(captured.out)
    assert {"contacts", "associations", "owners"} <= {s["tap_stream_id"] for s in discovered["streams"]}
    assert discovered["streams"][0]["schema"]["properties"]["email"]
    assert "METRIC" not in captured.out and "Install token refreshed" not in captured.out


def test_settings_accept_strings_and_have_defaults():
    settings = Settings.from_config({"max_run_seconds": "60", "continuous": "TRUE", "portal_id": "42"})
    assert settings.max_run_seconds == 60 and settings.continuous is True and settings.portal_id == 42
    defaults = Settings.from_config({})
    assert (defaults.max_run_seconds, defaults.rest_poll_interval_seconds, defaults.poll_interval_seconds,
            defaults.portal_id) == (3600, 3600, 30, None)
    with pytest.raises(ValueError):
        Settings.from_config({"continuous": "maybe"})
    with pytest.raises(ValueError):
        Settings.from_config({"journal_entries_per_batch": 101})


def test_delete_unused_subscriptions_defaults_to_true_and_accepts_booleans_and_strings():
    assert Settings.from_config({}).delete_unused_subscriptions is True
    assert Settings.from_config({"delete_unused_subscriptions": None}).delete_unused_subscriptions is True
    assert Settings.from_config({"delete_unused_subscriptions": ""}).delete_unused_subscriptions is True
    assert Settings.from_config({"delete_unused_subscriptions": True}).delete_unused_subscriptions is True
    assert Settings.from_config({"delete_unused_subscriptions": False}).delete_unused_subscriptions is False
    assert Settings.from_config({"delete_unused_subscriptions": "FALSE"}).delete_unused_subscriptions is False
    assert Settings.from_config({"delete_unused_subscriptions": "true"}).delete_unused_subscriptions is True
    with pytest.raises(ValueError, match="delete_unused_subscriptions"):
        Settings.from_config({"delete_unused_subscriptions": "maybe"})


def test_sigterm_and_sigint_ask_the_run_to_stop():
    previous = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        stop = threading.Event()
        tap_hubspot_v2.install_stop_handlers(stop)
        # raise_signal delivers to this thread and runs the Python handler before it returns. os.kill
        # could land on another thread, leaving the handler to run only after a timed wait gave up.
        signal.raise_signal(signal.SIGTERM)
        assert stop.is_set()
        stop.clear()
        signal.raise_signal(signal.SIGINT)
        assert stop.is_set()
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def test_config_portal_id_must_match_the_token(tmp_path, monkeypatch):
    config = write_json(tmp_path, "config.json", dict(CONFIG, portal_id=1))
    cat = write_json(tmp_path, "catalog.json", {"streams": []})
    with patch.object(InstallAuth, "portal_id", return_value=2):
        with pytest.raises(ValueError, match="portal"):
            tap_hubspot_v2.run(parse(monkeypatch, "-c", config, "--catalog", cat))


def auth_with(session):
    clock = FakeClock()
    return InstallAuth("id", "secret", "refresh", 30, session=session, now=clock.now), clock


def test_install_token_refresh_reads_the_portal_from_hub_id():
    session = MagicMock()
    session.post.return_value = response(200, {"access_token": "t1", "refresh_token": "r2", "expires_in": 1800,
                                               "hub_id": 777})
    auth, _ = auth_with(session)
    assert auth.portal_id() == 777
    assert auth.access_token() == "t1"
    assert session.post.call_count == 1
    session.get.assert_not_called()
    assert session.post.call_args.kwargs["data"]["grant_type"] == "refresh_token"
    assert auth.refresh_token == "r2"


def test_install_token_portal_falls_back_to_token_info():
    session = MagicMock()
    session.post.return_value = response(200, {"access_token": "t1", "expires_in": 1800})
    session.get.return_value = response(200, {"hub_id": 555})
    auth, _ = auth_with(session)
    assert auth.portal_id() == 555
    assert session.get.call_args.args[0].endswith("/oauth/v1/access-tokens/t1")


def test_install_token_is_refreshed_before_it_expires():
    session = MagicMock()
    session.post.return_value = response(200, {"access_token": "t1", "expires_in": 1800, "hub_id": 1})
    auth, clock = auth_with(session)
    auth.access_token()
    clock.advance(1800 - 300 + 1)
    auth.access_token()
    assert session.post.call_count == 2


def test_refused_refresh_is_redacted():
    session = MagicMock()
    session.post.return_value = response(400, text="bad refresh_token refresh secret")
    auth, _ = auth_with(session)
    with pytest.raises(AuthError) as raised:
        auth.access_token()
    assert "secret" not in str(raised.value).replace("refresh_token", "")


def test_crm_client_refreshes_once_on_401_and_maps_403():
    auth = MagicMock()
    auth.access_token.return_value = "t"
    auth.redact.side_effect = str
    session = MagicMock()
    session.request.side_effect = [response(401), response(200, {"results": []}), response(403, text="scope")]
    crm = CrmClient(auth, 30, session=session)
    assert crm.get("/crm/v3/owners") == {"results": []}
    auth.refresh.assert_called_once()
    with pytest.raises(CrmAccessError):
        crm.get("/crm/v3/owners")
