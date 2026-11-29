import datetime
import logging
import time

import update_checker
from aprsd import packets
from aprsd import threads as aprsd_threads

import aprsd_trip_extension

LOG = logging.getLogger("APRSD")


def signal_handler(sig, frame):
    """Stop all APRSD threads and write the packet tracking stores to disk."""
    # APRSDThreadList holds every thread started through APRSDThread.
    aprsd_threads.APRSDThreadList().stop_all()
    if "subprocess" not in str(frame):
        LOG.info(
            f"Ctrl+C, Sending all threads exit! Can take up to 10 seconds {datetime.datetime.now()}",
        )
        time.sleep(1.5)
        packets.PacketTrack().save()
        packets.WatchList().save()
        packets.SeenList().save()


def _check_version():
    # check for a newer version
    try:
        check = update_checker.UpdateChecker()
        result = check.check("aprsd-trip-extension", aprsd_trip_extension.__version__)
        if result:
            # Looks like there is an updated version.
            return 1, result
        else:
            return 0, "APRSD trip extension is up to date"
    except Exception:
        # probably can't get in touch with pypi for some reason
        # Lets put up an error and move on.  We might not
        # have internet in this aprsd deployment.
        return (
            1,
            "Couldn't check for new version of APRSD Extension (aprsd-trip-extension)",
        )
