from pathlib import Path

from airflow.sdk import task

from orchestration.tasks.data_quality.conformite import (
    CONFORMITE_FMT_TYPE,
    CONFORMITE_LABEL_TYPE,
)
from orchestration.tasks.enums import FileType
import polars as pl

from orchestration.tasks.models import DfReader, DfWriter
from orchestration.tasks.remediation.journal import append_journal, journal_writer
from remediation.conformite import label_remediation, text_format_remediation
from remediation.journal import count_changes, journal_entries


@task()
def conformite_format_remediation(
    cfg: CONFORMITE_FMT_TYPE, transformations: dict[str, str], data_dir: Path
) -> None:
    for name, patterns in cfg.items():
        df = DfReader(data_dir / f"{name}.parquet", FileType.PARQUET).read()
        nb_total = df.height
        entries = []

        for columns, regex in patterns:
            if regex in transformations:
                df_before = df
                df = text_format_remediation(df, columns, regex, transformations[regex])
                entries.append(
                    journal_entries(
                        name,
                        "Conformité",
                        transformations[regex],
                        count_changes(df_before, df, columns),
                        nb_total,
                    )
                )

        DfWriter(data_dir / f"{name}.parquet", FileType.PARQUET).write(df)

        if entries:
            append_journal(journal_writer(data_dir), pl.concat(entries))


@task()
def conformite_label_remediation(cfg: CONFORMITE_LABEL_TYPE, data_dir: Path) -> None:
    for name, (columns, labels) in cfg.items():
        # On ignore les labels numériques
        labels_str = [label for label in labels if isinstance(label, str)]

        if labels_str:
            df = DfReader(data_dir / f"{name}.parquet", FileType.PARQUET).read()
            df_res = label_remediation(df, columns, labels_str)
            DfWriter(data_dir / f"{name}.parquet", FileType.PARQUET).write(df_res)

            append_journal(
                journal_writer(data_dir),
                journal_entries(
                    name,
                    "Conformité",
                    "closest_label",
                    count_changes(df, df_res, columns),
                    df.height,
                ),
            )
