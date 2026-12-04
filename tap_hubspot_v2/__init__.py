"""
tap-hubspot-v2: HubSpot CRM changes from the Webhooks Journal, emitted as
partial records for a target that merges. See docs/CONTRACT.md.
"""
import signal
import sys
import threading

import singer
from singer import utils

from tap_hubspot_v2 import discovery
from tap_hubspot_v2.auth import InstallAuth
from tap_hubspot_v2.crm_client import CrmClient
from tap_hubspot_v2.journal_client import JournalClient
from tap_hubspot_v2.output import Emitter, RunSummary
from tap_hubspot_v2.sync import Settings, SystemClock, sync

LOGGER = singer.get_logger()

REQUIRED_CONFIG_KEYS = ("client_id", "client_secret", "refresh_token")


def parse_args():
    """Singer's standard arguments, from sys.argv, with the config checked."""
    args = utils.parse_args(REQUIRED_CONFIG_KEYS)
    check_config(args.config)
    return args


def check_config(config):
    # singer only checks that the keys are present.
    missing = [key for key in REQUIRED_CONFIG_KEYS if not config.get(key)]
    if missing:
        raise ValueError("Config is missing: {}".format(", ".join(missing)))


def selected_catalog(args):
    """The catalog to sync, as a dict: --catalog, or the older --properties."""
    if args.catalog:
        return args.catalog.to_dict()
    if args.properties:
        return args.properties
    raise ValueError("Sync needs a catalog. Write one with --discover, select streams in it, "
                     "and pass it with --catalog.")


def install_stop_handlers(stop):
    """SIGTERM and SIGINT let the current batch finish, then the run writes STATE and exits."""
    def handle(signum, _frame):
        LOGGER.info("Received signal %s; stopping after the current batch", signum)
        stop.set()
    signal.signal(signal.SIGTERM, handle)
    signal.signal(signal.SIGINT, handle)


def run(args):
    config = args.config
    settings = Settings.from_config(config)
    auth = InstallAuth(config["client_id"], config["client_secret"], config["refresh_token"],
                       settings.request_timeout, redirect_uri=config.get("redirect_uri"))
    crm = CrmClient(auth, settings.request_timeout)

    if args.discover:
        singer.Catalog.from_dict(discovery.discover(crm)).dump()
        sys.stdout.write("\n")
        return

    catalog = selected_catalog(args)
    portal_id = auth.portal_id()
    if settings.portal_id is not None and settings.portal_id != portal_id:
        raise ValueError("Config portal_id {} is not the refresh token's portal {}".format(
            settings.portal_id, portal_id))
    client = JournalClient(config["client_id"], config["client_secret"], portal_id, settings.request_timeout,
                           redactor=auth.redact)
    stop = threading.Event()
    install_stop_handlers(stop)
    summary = RunSummary()
    emitter = Emitter(summary)
    try:
        sync(settings, catalog, args.state, client=client, crm=crm, emitter=emitter, summary=summary,
             clock=SystemClock(), stop=stop)
    finally:
        emitter.close()


@utils.handle_top_exception(LOGGER)
def main():
    run(parse_args())


if __name__ == "__main__":
    main()
