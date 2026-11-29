import logging
import signal
import sys

import click
from aprsd import cli_helper, packets
from aprsd import threads as aprsd_threads
from aprsd.client.client import APRSDClient
from aprsd.packets import core
from aprsd.packets import log as packet_log
from aprsd.stats import collector
from aprsd.threads import keepalive, rx, service
from aprsd.threads import stats as stats_thread
from aprsd.threads.stats import StatsLogThread
from oslo_config import cfg

import aprsd_trip_extension

# Import the extension's configuration options
from aprsd_trip_extension import (  # noqa
    cmds,
    conf,
    utils,
)

CONF = cfg.CONF
LOG = logging.getLogger("APRSD")

# The default filter to force APRSIS servers to
# ignore all non-beacon packets.
# http://www.aprs-is.net/javAPRSFilter.aspx
DEFAULT_FILTER = "-t/imqunwo"


class APRSDTripListenProcessThread(rx.APRSDFilterThread):
    def __init__(self, packet_queue, log_packets=False):
        super().__init__("TRIPListenPKT", packet_queue)
        self.log_packets = log_packets

    def print_packet(self, packet):
        if self.log_packets:
            packet_log.log(packet)

    def process_packet(self, packet: type[core.Packet]):
        """Process a packet."""
        if isinstance(packet, packets.BeaconPacket):
            LOG.info(f"BeaconPacket: {packet}")
        else:
            LOG.info(f"Unknown packet: {packet}")


def run_listen(log_packets=False, enable_packet_stats=False):
    # Make sure we have 1 client transport enabled
    if not APRSDClient.is_enabled():
        LOG.error("No Clients are enabled in config.")
        sys.exit(-1)

    if not APRSDClient.is_configured():
        LOG.error("APRS client is not properly configured in config file.")
        sys.exit(-1)

    # Creates the client object before any thread starts, so the threads
    # inherit a live connection.
    LOG.info("Creating client connection")
    aprs_client = APRSDClient()
    LOG.info(aprs_client)
    if not aprs_client.login_success():
        msg = f"Login Failure: {aprs_client.login_failure()}"
        LOG.error(msg)
        print(msg)
        sys.exit(-1)

    aprs_client.set_filter(DEFAULT_FILTER)

    # Load the saved tracking data, so this process writes the full history
    # back on exit instead of overwriting it with this session only.
    LOG.debug("Loading saved objects.")
    packets.PacketTrack().load()
    packets.WatchList().load()
    packets.SeenList().load()

    listen_threads = service.ServiceThreads()
    listen_threads.register(keepalive.KeepAliveThread())
    listen_threads.register(stats_thread.APRSDStatsStoreThread())
    listen_threads.register(rx.APRSDRXThread(packet_queue=aprsd_threads.packet_queue))
    listen_threads.register(
        APRSDTripListenProcessThread(
            packet_queue=aprsd_threads.packet_queue,
            log_packets=log_packets,
        )
    )
    if enable_packet_stats:
        listen_threads.register(StatsLogThread())

    LOG.info("Starting all threads")
    listen_threads.start()
    listen_threads.join()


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

    signal.signal(signal.SIGINT, utils.signal_handler)
    signal.signal(signal.SIGTERM, utils.signal_handler)

    LOG.info(f"APRSD trip listen Started version: {aprsd_trip_extension.__version__}")

    CONF.log_opt_values(LOG, logging.DEBUG)
    collector.Collector()

    run_listen(log_packets, enable_packet_stats)
