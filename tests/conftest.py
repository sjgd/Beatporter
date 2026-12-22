"""Shared test setup."""

import logging
from logging.handlers import RotatingFileHandler

# Importing these sets up logging, so import them all before removing the handlers
import src.spotify_search
import src.spotify_utils
import src.utils  # noqa: F401

# Tests must not write to the live run logs
for _handler in logging.getLogger().handlers[:]:
    if isinstance(_handler, RotatingFileHandler):
        logging.getLogger().removeHandler(_handler)
        _handler.close()
