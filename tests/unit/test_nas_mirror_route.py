"""Offline checks for the enrolled Tailscale route. No live traffic."""

import base64
import hashlib
import json
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from scripts.database import alphadb_mirror_maintenance as maintenance
from scripts.database import alphadb_mirror_route as route
from scripts.database import alphadb_nas_mirror as m


def enrolled(tmp_path):
    profile = dict(
        spool=str(tmp_path),
        link="fixture",
        source=dict(host="localhost", port=5432, database="db", cluster="1", oid=1),
        target=dict(host="192.168.12.3", port=15432, database="db", cluster="2", oid=2),
    )
    client, peer = "100.64.20.1", "100.64.20.2"
    state = {
        "BackendState": "Running",
        "Self": dict(Online=True, ID="A", TailscaleIPs=[client]),
        "Peer": {"B": dict(Online=True, ID="B", TailscaleIPs=[peer])},
    }
    fingerprint = (
        base64.b64encode(hashlib.sha256(b"example").digest()).decode().rstrip("=")
    )
    pin = dict(
        version=1,
        binding=route.binding(profile),
        client=client,
        peer=peer,
        client_node=route.digest(b"A"),
        peer_node=route.digest(b"B"),
        user="example",
        key="local_key",
        public_sha256=route.digest(b"ssh-ed25519 fixture"),
        host_fp="SHA256:" + fingerprint,
        host_key=base64.b64encode(b"example").decode(),
    )
    return profile, pin, state


@pytest.mark.parametrize(
    "case",
    [
        "target",
        "username",
        "peer_id",
        "peer_ip",
        "self_id",
        "offline",
        "duplicate",
        "binding",
        "key",
        "host_key",
        "stopped",
        "unmapped",
    ],
)
def test_pin_rejects_substitutions(tmp_path, case):
    profile, pin, state = enrolled(tmp_path)
    pub = "ssh-ed25519 fixture comment"
    route.validate(profile, pin, state, pub)
    peer = state["Peer"]["B"]
    if case == "target":
        profile["target"]["port"] += 1
    elif case == "username":
        pin["user"] = "-bad"
    elif case == "peer_id":
        peer["ID"] = "C"
    elif case == "peer_ip":
        peer["TailscaleIPs"] = ["100.64.20.5"]
    elif case == "self_id":
        state["Self"]["ID"] = "new"
    elif case == "offline":
        peer["Online"] = False
    elif case == "unmapped":
        peer["InNetworkMap"] = False
    elif case == "duplicate":
        state["Peer"]["C"] = peer.copy()
    elif case == "binding":
        profile["source"]["oid"] += 1
    elif case == "key":
        pub = "ssh-ed25519 other"
    elif case == "host_key":
        pin["host_key"] = base64.b64encode(b"changed").decode()
    elif case == "stopped":
        state["BackendState"] = "Stopped"
    with pytest.raises(m.Blocked):
        route.validate(profile, pin, state, pub)


def test_listener_must_belong_to_ssh_and_be_loopback():
    text = " TCP 127.0.0.1:51000 0.0.0.0:0 LISTENING 80"
    assert route.owns_listener(text, 51000, 80)
    assert not route.owns_listener(text, 51000, 8)
    assert not route.owns_listener(text.replace("127.0.0.1", "0.0.0.0"), 51000, 80)
    assert not route.owns_listener(text, 51001, 80)


def test_target_only_relay_and_original_identity_check(monkeypatch, tmp_path):
    profile, _, _ = enrolled(tmp_path)
    url = "postgresql://example:fixture@192.168.12.3:15432/db"
    monkeypatch.setenv("NASPG_URL", url)
    for k in ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(
        m, "read", lambda *_: {"database": {"url": "postgresql://x:y@localhost/db"}}
    )
    conn = MagicMock()
    connect = MagicMock(return_value=conn)
    monkeypatch.setattr(m.psycopg2, "connect", connect)
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = ("2", 2, False, "on")
    m.connection({**profile, "relay_port": 55000}, "target")
    assert connect.call_args.kwargs["host"] == "192.168.12.3"
    assert connect.call_args.kwargs["port"] == 15432
    routed = route.Forwarded(profile, SimpleNamespace(poll=lambda: None), 51000)
    routed.destination = MagicMock(return_value=("127.0.0.1", 51000))
    m.connection(routed, "target", writable=True)
    assert connect.call_args.kwargs["host"] == "127.0.0.1"
    assert connect.call_args.kwargs["port"] == 51000
    assert conn.set_session.call_args.kwargs["readonly"] is False
    cursor.fetchone.return_value = ("1", 1, False, "on")
    m.connection(routed, "source")
    assert connect.call_args.kwargs["host"] == "localhost"
    assert connect.call_args.kwargs["port"] == 5432
    conn.reset_mock()
    with pytest.raises(m.Blocked, match="identity"):
        m.connection(routed, "target", writable=True)
    assert (
        conn.set_session.call_count == 1
        and conn.set_session.call_args.kwargs["readonly"]
    )
    conn.close.assert_called_once()
    monkeypatch.setenv("NASPG_URL", url.replace("192.168.12.3", "127.0.0.1"))
    with pytest.raises(m.Blocked, match="enrolled"):
        m.connection(routed, "target")


def test_scheduled_relay_defers_full_copy_only(monkeypatch, tmp_path):
    profile = route.Forwarded(enrolled(tmp_path)[0], None, 51000)
    calls = []
    monkeypatch.setattr(m, "sync", lambda _: dict(status="current", generation="g"))
    monkeypatch.setattr(maintenance, "due", lambda *args: True)
    monkeypatch.setattr(
        maintenance, "check", lambda p, k: calls.append(k) or dict(at="a", ended="b")
    )
    result = maintenance.scheduled(profile)
    assert "daily" in calls and "weekly" not in calls and result["weekly_pending_lan"]
    assert not (tmp_path / "weekly.json").exists()


def test_tunnel_cleanup_and_failure_closed(monkeypatch, tmp_path):
    events = []

    @contextmanager
    def forward(profile):
        events.append("open")
        try:
            yield route.Forwarded(profile, None, 51000)
        finally:
            events.append("closed")

    monkeypatch.setattr(route, "tunnel", forward)
    monkeypatch.setattr(m, "PROFILE", tmp_path / "test.json")
    m.PROFILE.write_text(json.dumps(enrolled(tmp_path)[0]), encoding="utf8")
    monkeypatch.setattr(m.sys, "argv", ["mirror", "scheduled", "--tailscale"])

    def fail(profile):
        assert isinstance(profile, route.Forwarded)
        raise m.Blocked("guard failed")

    monkeypatch.setattr(maintenance, "scheduled", fail)
    assert m.main() == 2 and events == ["open", "closed"]
    monkeypatch.setattr(m.sys, "argv", ["mirror", "enable-delta", "--tailscale"])
    assert m.main() == 2 and events == ["open", "closed"]


def test_lost_tunnel_retry_never_falls_back_to_lan(monkeypatch, tmp_path):
    monkeypatch.setattr(m, "PROFILE", tmp_path / "test.json")
    m.PROFILE.write_text(json.dumps(enrolled(tmp_path)[0]), encoding="utf8")
    monkeypatch.setattr(m.sys, "argv", ["mirror", "scheduled", "--tailscale"])

    @contextmanager
    def lost(profile):
        yield route.Forwarded(profile, SimpleNamespace(poll=lambda: 1), 51000)

    def check_destination(profile):
        profile.destination()
        pytest.fail("lost tunnel reached the unforwarded path")

    monkeypatch.setattr(route, "tunnel", lost)
    monkeypatch.setattr(maintenance, "scheduled", check_destination)
    assert m.main() == 3
    alert = m.read(tmp_path / "alert.json")
    assert alert["active"] and alert["status"] == "retry"
    assert alert["route"] == "tailscale_ssh"
