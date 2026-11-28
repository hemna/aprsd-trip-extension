import datetime
import logging
import signal
import sys
import time

import click
from aprsd import cli_helper, packets
from aprsd import threads as aprsd_threads
from aprsd.client.client import APRSDClient
from aprsd.packets import core
from aprsd.packets import log as packet_log
from aprsd.stats import collector
from aprsd.threads import keepalive, rx
from aprsd.threads import stats as stats_thread
from aprsd.threads.aprsd import APRSDThread
from loguru import logger
from oslo_config import cfg

import aprsd_trip_extension

# Import the extension's configuration options
from aprsd_trip_extension import (  # noqa
    cmds,
    conf,  # noqa
    utils,
)

CONF = cfg.CONF
LOG = logging.getLogger("APRSD")
LOGU = logger

# The default filter to force APRSIS servers to
# ignore all non-beacon packets.
# http://www.aprs-is.net/javAPRSFilter.aspx
DEFAULT_FILTER = "-t/imqunwo"


def signal_handler(sig, frame):
    print("signal_handler: called")
    # APRSD based threads are automatically added
    # to the APRSDThreadList when started.
    # This will tell them all to stop.
    aprsd_threads.APRSDThreadList().stop_all()
    if "subprocess" not in str(frame):
        LOG.info(
            "Ctrl+C, Sending all threads exit! Can take up to 10 seconds {}".format(
                datetime.datetime.now(),
            ),
        )
        time.sleep(1.5)
        packets.PacketTrack().save()
        packets.WatchList().save()
        packets.SeenList().save()


class APRSDTripListenProcessThread(rx.APRSDFilterThread):
    def __init__(self, packet_queue, log_packets=False):
        super().__init__(packet_queue=packet_queue)
        self.log_packets = log_packets
        # set the initial filter
        # LOG.error("SETTING FILTER")
        # aprs_client = client_factory.create()
        # aprs_client.set_filter("-t/imqunwo b/KM*/K2*")

    def print_packet(self, packet):
        if self.log_packets:
            packet_log.log(packet)

    def process_packet(self, packet: type[core.Packet]):
        """Process a packet."""
        if isinstance(packet, packets.BeaconPacket):
            LOG.info(f"BeaconPacket: {packet}")
        else:
            LOG.info(f"Unknown packet: {packet}")


class ListenStatsThread(APRSDThread):
    """Log the stats from the PacketList."""

    def __init__(self):
        super().__init__("PacketStatsLog")
        self._last_total_rx = 0
        self.period = 31

    def loop(self):
        if self.loop_count % self.period == 0:
            # log the stats every 10 seconds
            stats_json = collector.Collector().collect()
            stats = stats_json["PacketList"]
            total_rx = stats["rx"]
            packet_count = len(stats["packets"])
            rx_delta = total_rx - self._last_total_rx
            rate = rx_delta / self.period

            # Log summary stats
            LOGU.opt(colors=True).info(
                f"<green>RX Rate: {rate:.2f} pps</green>  "
                f"<yellow>Total RX: {total_rx}</yellow> "
                f"<red>RX Last {self.period} secs: {rx_delta}</red> "
                f"<white>Packets in PacketListStats: {packet_count}</white>",
            )
            self._last_total_rx = total_rx

            # Log individual type stats
            for k, v in stats["types"].items():
                thread_hex = f"fg {utils.hex_from_name(k)}"
                LOGU.opt(colors=True).info(
                    f"<{thread_hex}>{k:<15}</{thread_hex}> "
                    f"<blue>RX: {v['rx']}</blue> <red>TX: {v['tx']}</red>",
                )
        time.sleep(1)


@cmds.trip.command()
@cli_helper.add_options(cli_helper.common_options)
@click.option(
    "--log-packets",
    default=False,
    is_flag=True,
    help="Log incoming packets.",
)
@click.option(
    "--enable-packet-stats",
    default=False,
    is_flag=True,
    help="Enable packet stats periodic logging.",
)
@click.pass_context
@cli_helper.process_standard_options
def listen(
    ctx,
    log_packets,
    enable_packet_stats,
):
    """Listen for beacons for specific callsigns for the TRIP service.

    This is part of the TRIP service that is used to log "trip" beacons to
    the haminfo database.  When a new ham starts a trip, this service updates
    the aprsis filters to listen to beacons and status packets for the callsign
    that started the trip.  All beacons will be logged to the database.
    When the trip is ended, the filters are updated to stop listening for
    beacons for that callsign.

    """

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    LOG.info(f"APRSD trip listen Started version: {aprsd_trip_extension.__version__}")

    listen_threads = aprsd_threads.APRSDThreadRegistry()
    listen_threads.register(keepalive.KeepAliveThread())
    listen_threads.register(stats_thread.APRSDStatsStoreThread())
    listen_threads.register(
        APRSDTripListenProcessThread(
            packet_queue=aprsd_threads.packet_queue,
            log_packets=log_packets,
        )
    )
    if enable_packet_stats:
        listen_threads.register(ListenStatsThread())

    listen_threads.start()
    listen_threads.join()

    CONF.log_opt_values(LOG, logging.DEBUG)
    collector.Collector()

    # Initialize the client factory and create
    # The correct client object ready for use
    # Make sure we have 1 client transport enabled
    if not APRSDClient().is_enabled():
        LOG.error("No Clients are enabled in config.")
        sys.exit(-1)

    # Creates the client object
    LOG.info("Creating client connection")
    aprs_client = APRSDClient()
    LOG.info(aprs_client)
    if not aprs_client.login_success:
        # We failed to login, will just quit!
        msg = f"Login Failure: {aprs_client.login_failure}"
        LOG.error(msg)
        print(msg)
        sys.exit(-1)
