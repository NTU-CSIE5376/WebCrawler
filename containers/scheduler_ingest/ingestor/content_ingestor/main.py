from ..libs.worker import run
from .database import ContentDatabase
from .service import ContentIngestor


def _database(dsn, _config):
    return ContentDatabase(dsn=dsn)


if __name__ == "__main__":
    run("content_ingestor", ContentIngestor, _database)
