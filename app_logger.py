import logging
import os
import sys
from logging.handlers import RotatingFileHandler

_logger = None


def _log_dir():
    if sys.platform == "darwin":
        base = os.path.join(os.path.expanduser("~"), "Library", "Logs", "Slate")
    else:
        base = os.path.join(os.path.expanduser("~"), ".slate")
    os.makedirs(base, exist_ok=True)
    return base


def get_logger():
    global _logger
    if _logger is not None:
        return _logger
    logger = logging.getLogger("slate")
    logger.setLevel(logging.INFO)
    try:
        handler = RotatingFileHandler(
            os.path.join(_log_dir(), "slate.log"),
            maxBytes=1_000_000, backupCount=3, encoding="utf-8"
        )
    except OSError:
        handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logger.addHandler(handler)
    logger.propagate = False
    _logger = logger
    return logger
