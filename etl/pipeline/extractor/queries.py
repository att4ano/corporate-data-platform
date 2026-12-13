from pathlib import Path

from ..config import SOURCES


ROOT = Path(__file__).parent
SOURCE_SQL = {source: (ROOT / "sources" / f"{source}.sql").read_text() for source in SOURCES}
CHANGED_MOVEMENTS = (ROOT / "changed_movements.sql").read_text()
INVALID_REVISIONS = (ROOT / "invalid_revisions.sql").read_text().format(**SOURCE_SQL)
