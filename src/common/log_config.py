"""One shared logging setup for every script in the project."""
import logging
import os


def setup_logging() -> None:
    """Send logs to stdout with timestamp, level and module name.

    The level comes from the LOG_LEVEL env var (default INFO).
    """
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)-7s %(name)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )