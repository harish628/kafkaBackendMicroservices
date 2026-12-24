import logging
import os
from logging.handlers import RotatingFileHandler


def get_logger(service_name: str) -> logging.Logger:
    log_dir = os.getenv("LOG_DIR", "logs")
    os.makedirs(log_dir, exist_ok=True)

    logger = logging.getLogger(service_name)
    if logger.handlers:          # avoid duplicate handlers
        return logger

    logger.setLevel(os.getenv("LOG_LEVEL", "INFO"))
    fmt = logging.Formatter(
        "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s"
    )

    console = logging.StreamHandler()
    console.setFormatter(fmt)
    logger.addHandler(console)

    file_handler = RotatingFileHandler(
        os.path.join(log_dir, f"{service_name}.log"),
        maxBytes=5_000_000,      # 5 MB per file
        backupCount=3,           # keep 3 old files
    )
    file_handler.setFormatter(fmt)
    logger.addHandler(file_handler)

    return logger