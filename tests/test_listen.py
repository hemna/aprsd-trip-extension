"""Tests for the trip listen command wiring."""

import queue
import signal as signal_module
import subprocess
import sys

import pytest
from aprsd.threads.aprsd import APRSDThread

from aprsd_trip_extension import utils
from aprsd_trip_extension.cmds import listen as listen_cmd


class FakeClient:
    instances = 0
    order = None
    logged_in = True
    filter = None

    def __init__(self):
        type(self).instances += 1
        self.order.append("client")

    @staticmethod
    def is_enabled():
        return True

    @staticmethod
    def is_configured():
        return True

    def set_filter(self, value):
        type(self).filter = value

    def login_success(self):
        return type(self).logged_in

    def login_failure(self):
        return "bad password"


class RecorderThread(APRSDThread):
    """A thread that records start/join instead of running."""

    def __init__(self, name, order):
        super().__init__(name)
        self.order = order

    def loop(self):
        return True

    def start(self):
        self.order.append(("start", self.name))

    def join(self, timeout=None):
        self.order.append(("join", self.name))


def _wire(monkeypatch):
    """Replace the client, threads and stores with recorders."""
    order = []
    fake = type("Fake", (FakeClient,), {"instances": 0, "order": order})
    monkeypatch.setattr(listen_cmd, "APRSDClient", fake)

    loads = []

    def make_thread(name):
        return lambda *args, **kwargs: RecorderThread(name, order)

    def make_store(name):
        return lambda *args, **kwargs: type(
            "Store",
            (),
            {
                "load": lambda self: loads.append(name),
                "save": lambda self: None,
            },
        )()

    monkeypatch.setattr(
        listen_cmd.keepalive, "KeepAliveThread", make_thread("KeepAlive")
    )
    monkeypatch.setattr(
        listen_cmd.stats_thread, "APRSDStatsStoreThread", make_thread("StatsStore")
    )
    monkeypatch.setattr(listen_cmd.rx, "APRSDRXThread", make_thread("RX_PKT"))
    monkeypatch.setattr(
        listen_cmd, "APRSDTripListenProcessThread", make_thread("TRIPListenPKT")
    )
    monkeypatch.setattr(listen_cmd, "StatsLogThread", make_thread("PacketStatsLog"))
    for store in ("PacketTrack", "WatchList", "SeenList"):
        monkeypatch.setattr(listen_cmd.packets, store, make_store(store))

    monkeypatch.setattr(listen_cmd.CONF, "log_opt_values", lambda *a, **k: None)
    listen_cmd.service.ServiceThreads().threads.clear()
    return order, loads, fake


def test_process_thread_sets_its_name():
    thread = listen_cmd.APRSDTripListenProcessThread(packet_queue=queue.Queue())
    assert thread.name == "TRIPListenPKT"


def test_listen_command_is_registered():
    # Fresh interpreter: importing the listen module directly would register
    # the command even when the extension entry module forgets to import it.
    code = (
        "import aprsd_trip_extension.extension;"
        "from aprsd.main import cli;"
        "print('listen' in cli.commands['trip'].commands)"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False
    )
    assert result.stdout.strip() == "True", result.stderr


def test_run_listen_creates_client_before_threads(monkeypatch):
    order, loads, fake = _wire(monkeypatch)

    listen_cmd.run_listen()

    assert fake.instances == 1
    assert order[0] == "client"
    assert ("start", "RX_PKT") in order
    assert ("start", "TRIPListenPKT") in order
    assert loads == ["PacketTrack", "WatchList", "SeenList"]
    assert fake.filter == listen_cmd.DEFAULT_FILTER


def test_run_listen_registers_stats_thread_when_enabled(monkeypatch):
    order, _, _ = _wire(monkeypatch)

    listen_cmd.run_listen(enable_packet_stats=True)

    assert ("start", "PacketStatsLog") in order


def test_run_listen_exits_on_login_failure(monkeypatch):
    _wire(monkeypatch)
    monkeypatch.setattr(
        listen_cmd,
        "APRSDClient",
        type("F", (FakeClient,), {"logged_in": False, "order": [], "instances": 0}),
    )

    with pytest.raises(SystemExit):
        listen_cmd.run_listen()


def test_signal_handler_saves_stores(monkeypatch):
    events = []

    class Store:
        def __init__(self, name):
            self.name = name

        def load(self):
            events.append(("load", self.name))

        def save(self):
            events.append(("save", self.name))

    for name in ("PacketTrack", "WatchList", "SeenList"):
        monkeypatch.setattr(utils.packets, name, lambda name=name: Store(name))
    monkeypatch.setattr(utils.time, "sleep", lambda seconds: None)

    class ThreadList:
        def stop_all(self):
            events.append(("stop", None))

    monkeypatch.setattr(utils.aprsd_threads, "APRSDThreadList", ThreadList)

    utils.signal_handler(signal_module.SIGINT, "main")

    store_events = [e for e in events if e[0] in ("load", "save")]
    assert store_events == [
        ("save", "PacketTrack"),
        ("save", "WatchList"),
        ("save", "SeenList"),
    ]
