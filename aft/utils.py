import re
import logging


def clean_string(string: str | None) -> str | None:
    if not string:
        return None

    clean = (
        ' '.join(string.split())
        .strip()
        .replace('\u2028', '')
        .replace('\u2029', '')
    )
    return clean
    

class ColoredFormatter(logging.Formatter):

    MESSAGE_FORMAT = '[%(name)s] %(levelname)s: %(message)s'

    RESET_CODE = '\x1b[0m'

    COLOR_MAPPER = {
        logging.DEBUG       : '\x1b[34m',  # Blue
        logging.INFO        : '\x1b[32m',  # Green
        logging.WARNING     : '\x1b[33m',  # Yellow
        logging.ERROR       : '\x1b[35m',  # Magenta
        logging.CRITICAL    : '\033[31m',  # Red
        logging.FATAL       : '\033[31m',  # Red
        logging.NOTSET      : '\x1b[37m',  # White
    }

    def color(self, message: str, level: int) -> str:
        color = self.COLOR_MAPPER.get(level, logging.DEBUG)
        return f'{color}{message}{self.RESET_CODE}'

    def format(self, record: logging.LogRecord) -> str:
        log_format = self.color(self.MESSAGE_FORMAT, record.levelno)
        formatter = logging.Formatter(log_format)
        return formatter.format(record)