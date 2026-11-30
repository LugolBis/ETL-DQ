from pathlib import Path

from airflow.sdk import task

from orchestration.tasks.enums import FileType
from orchestration.tasks.models import DfReader, DfWriter
from orchestration.tasks.remediation.journal import append_journal, journal_writer
from remediation.completude import mice_imputation
from remediation.journal import count_changes, journal_entries


@task()
def completude_remediation(cfg: dict[str, list[str]], data_dir: Path) -> None:
    for name, columns in cfg.items():
        df = DfReader(data_dir / f"{name}.parquet", FileType.PARQUET).read()

        df_res = mice_imputation(df, columns)

        DfWriter(data_dir / f"{name}.parquet", FileType.PARQUET).write(df_res)

        append_journal(
            journal_writer(data_dir),
            journal_entries(
                name,
                "Complétude",
                "mice",
                count_changes(df, df_res, columns),
                df.height,
            ),
        )
