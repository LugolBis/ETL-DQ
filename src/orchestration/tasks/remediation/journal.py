from pathlib import Path

from polars import DataFrame

from orchestration.tasks.enums import FileType
from orchestration.tasks.models import DfWriter

JOURNAL_NAME = "remediation_log.parquet"


def journal_writer(data_dir: Path) -> DfWriter:
    return DfWriter(data_dir / "data_quality" / JOURNAL_NAME, FileType.PARQUET)


def append_journal(df_w: DfWriter, entries: DataFrame) -> None:
    """Ajoute `entries` au journal (append-only, comme les fichiers de mesures)."""
    if entries.height > 0:
        df_w.update(entries)
