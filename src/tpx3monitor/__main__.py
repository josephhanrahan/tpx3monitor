import logging
import os
import sys

import caproto.server

from .ioc import Tpx3Monitor


def main():
    logging.basicConfig(
        level=logging.WARNING,
        stream=sys.stdout,
        format=("%(asctime)s.%(msecs)03d %(levelname)-8s | %(name)s::%(funcName)s:%(message)s"),
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    logging.getLogger("tpx3monitor").setLevel(os.getenv("LOG_LEVEL", "INFO").upper())
    ioc_options, run_options = caproto.server.ioc_arg_parser(
        default_prefix="TPX3MONITOR:",
        desc="IOC for monitoring Timepix3 raw data files written by Serval.",
    )

    ioc = Tpx3Monitor(**ioc_options)
    caproto.server.run(ioc.pvdb, **run_options)


if __name__ == "__main__":
    main()
