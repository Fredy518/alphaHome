"""Opt-in Tailscale transport for the existing, enrolled NAS database.

A pre-verified desktop only forwards TCP. No remote shell, database URL,
database passwords or new database credentials are needed on the desktop.
"""

import base64
from contextlib import contextmanager
import hashlib
from ipaddress import ip_address, ip_network
import json
import os
from pathlib import Path
import re
import socket
import subprocess
from tempfile import TemporaryDirectory
import time

from . import alphadb_nas_mirror as m

CONFIG = Path.home() / ".alphahome" / "nas_mirror_tailscale.json"
TAIL = ip_network("100.64.0.0/10")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def binding(profile):
    # A re-enrolment, new database or different LAN address requires explicit review.
    pair = {k: profile[k] for k in ("source", "target", "link")}
    return digest(json.dumps(pair, sort_keys=True, separators=(",", ":")).encode())


def validate(profile, pin, state, public_key):
    m.require(
        pin["version"] == 1 and binding(profile) == pin["binding"],
        "relay enrolment mismatch",
    )
    target = profile["target"]
    addr = ip_address(target["host"])
    m.require(
        addr.version == 4
        and addr.is_private
        and not addr.is_loopback
        and not addr.is_link_local
        and not addr.is_unspecified
        and 0 < target["port"] <= 65535,
        "invalid enrolled NAS endpoint",
    )
    m.require(state["BackendState"] == "Running", "Tailscale unavailable")
    me = state["Self"]
    m.require(
        me["Online"]
        and digest(me["ID"].encode()) == pin["client_node"]
        and ip_address(pin["client"]) in TAIL
        and pin["client"] in me["TailscaleIPs"],
        "unexpected Tailscale client",
    )
    peers = [p for p in state["Peer"].values() if pin["peer"] in p["TailscaleIPs"]]
    m.require(
        len(peers) == 1
        and pin["peer"] != pin["client"]
        and ip_address(pin["peer"]) in TAIL,
        "unexpected relay address",
    )
    peer = peers[0]
    m.require(
        peer["Online"]
        and peer.get("InNetworkMap", True)
        and digest(peer["ID"].encode()) == pin["peer_node"],
        "relay offline or changed",
    )
    m.require(re.fullmatch(r"[\w.][\w. -]{0,39}", pin["user"]), "invalid relay user")
    m.require(
        re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", pin["key"]), "invalid key file"
    )
    m.require(
        digest(" ".join(public_key.split()[:2]).encode()) == pin["public_sha256"],
        "relay client key changed",
    )
    key = base64.b64decode(pin["host_key"], validate=True)
    fingerprint = base64.b64encode(hashlib.sha256(key).digest()).decode().rstrip("=")
    m.require("SHA256:" + fingerprint == pin["host_fp"], "relay host key changed")


def environment():
    names = {
        "SYSTEMROOT",
        "WINDIR",
        "SYSTEMDRIVE",
        "USERNAME",
        "USERPROFILE",
        "HOMEDRIVE",
        "HOMEPATH",
        "TMP",
        "TEMP",
        "PROGRAMFILES",
        "PROGRAMDATA",
        "LOCALAPPDATA",
        "PATH",
    }
    return {k: v for k, v in os.environ.items() if k.upper() in names}


def run(command):
    result = subprocess.run(
        command,
        env=environment(),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=12,
        creationflags=subprocess.CREATE_NO_WINDOW,
    )
    m.require(result.returncode == 0, "relay prerequisite unavailable")
    return result.stdout


def owns_listener(lines, port, pid):
    # Language independent: a listening IPv4 endpoint has a wildcard foreign address.
    return any(
        len(row) == 5
        and row[:3] == ["TCP", f"127.0.0.1:{port}", "0.0.0.0:0"]
        and row[-1] == str(pid)
        for row in (s.split() for s in lines.splitlines())
    )


class Forwarded(dict):
    """Ephemeral capability, never accepted as a port from JSON or the environment."""

    def __init__(self, profile, proc, port):
        super().__init__(profile)
        self.proc = proc
        self.port = port
        self.pinned = binding(profile)

    def listening(self):
        m.require(self.pinned == binding(self), "relay target changed")
        if self.proc.poll() is not None:
            raise m.RelayUnavailable()
        netstat = Path(os.environ["SystemRoot"]) / "System32" / "netstat.exe"
        listing = run([str(netstat), "-ano", "-p", "tcp"]).decode(
            "ascii", errors="ignore"
        )
        return (
            owns_listener(listing, self.port, self.proc.pid)
            and self.proc.poll() is None
        )

    def destination(self):
        m.require(self.listening(), "unverified local relay listener")
        return "127.0.0.1", self.port


@contextmanager
def tunnel(profile):
    """Create a private, short-lived forward and clean it up on all normal exits."""
    m.require(os.name == "nt" and CONFIG.is_file(), "no enrolled Windows relay")
    with TemporaryDirectory(prefix="alphahome-ssh-") as tmp:
        proc = None
        try:
            pin = m.read(CONFIG)
            cli = Path(os.environ["ProgramFiles"]) / "Tailscale" / "tailscale.exe"
            state = json.loads(run([str(cli), "status", "--json"]))
            ssh_dir = Path.home() / ".ssh"
            key = ssh_dir / pin["key"]
            m.require(
                key.resolve().parent == ssh_dir.resolve() and key.is_file(),
                "bad relay key",
            )
            validate(profile, pin, state, Path(str(key) + ".pub").read_text("ascii"))
            known = Path(tmp) / "known_hosts"
            known.write_text(f"{pin['peer']} ssh-ed25519 {pin['host_key']}\n", "ascii")
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
            ssh = Path(os.environ["SystemRoot"]) / "System32" / "OpenSSH" / "ssh.exe"
            flags = [
                "StrictHostKeyChecking=yes",
                "HostKeyAlgorithms=ssh-ed25519",
                f'UserKnownHostsFile="{known.as_posix()}"',
                "GlobalKnownHostsFile=none",
                "UpdateHostKeys=no",
                "BatchMode=yes",
                "PreferredAuthentications=publickey",
                "NumberOfPasswordPrompts=0",
                "IdentitiesOnly=yes",
                "IdentityAgent=none",
                "PasswordAuthentication=no",
                "KbdInteractiveAuthentication=no",
                "ConnectTimeout=9",
                "ConnectionAttempts=1",
                "ExitOnForwardFailure=yes",
                "ServerAliveInterval=20",
                "ServerAliveCountMax=2",
            ]
            target = profile["target"]
            forward = f"127.0.0.1:{port}:{target['host']}:{target['port']}"
            command = [
                str(ssh),
                "-F",
                "none",
                "-N",
                "-T",
                "-C",
                "-i",
                str(key),
                "-b",
                pin["client"],
                "-l",
                pin["user"],
                *(v for flag in flags for v in ("-o", flag)),
                "-L",
                forward,
                pin["peer"],
            ]
            proc = subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env=environment(),
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
            try:
                # Wait for the owning listener, not just a successful TCP connect.
                # The first PostgreSQL connection performs the normal identity check.
                routed = Forwarded(profile, proc, port)
                deadline = time.monotonic() + 15
                while time.monotonic() < deadline:
                    m.require(proc.poll() is None, "SSH relay failed")
                    if routed.listening():
                        break
                    time.sleep(0.2)
                else:
                    raise m.RelayUnavailable()
                routed.destination()
            except BaseException:
                if proc.poll() is None:
                    proc.terminate()
                proc.wait(timeout=10)
                raise
        except (ConnectionError, TimeoutError, subprocess.TimeoutExpired):
            raise m.RelayUnavailable() from None
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
            raise m.Blocked("relay profile, peer or connection unavailable") from None
        try:
            yield routed
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=10)
