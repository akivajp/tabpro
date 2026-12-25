import logging
from rich.console import Console
from rich.logging import RichHandler

def _setup_logging():
    """
    Setup logging configuration.
    """
    # NOTE:
    #   既定では標準出力に書くため、aggregate -v > report.json のように
    #   標準出力をファイルへ送ると、レポートにログが混ざっていた。
    handler = RichHandler(
        console=Console(stderr=True),
    )
    logging.basicConfig(
        format='%(message)s',
        datefmt='[%X]',
        handlers=[handler],
    )
    logger = logging.getLogger('tabpro')
    logger.setLevel(logging.INFO)
    return logger

logger = _setup_logging()

__all__ = [
    'logger',
]
