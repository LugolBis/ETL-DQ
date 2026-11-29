from pathlib import Path

from airflow.sdk import task

from orchestration.tasks.data_quality.conformite import (
    CONFORMITE_FMT_TYPE,
    CONFORMITE_LABEL_TYPE,
)
from orchestration.tasks.enums import FileType
from orchestration.tasks.models import DfReader, DfWriter
from remediation.conformite import label_remediation, text_format_remediation


@task()
def conformite_format_remediation(
    cfg: CONFORMITE_FMT_TYPE, transformations: dict[str, str], data_dir: Path
) -> None:
    for name, patterns in cfg.items():
        df = DfReader(data_dir / f"{name}.parquet", FileType.PARQUET).read()

        for columns, regex in patterns:
            if regex in transformations:
                df = text_format_remediation(df, columns, regex, transformations[regex])

        DfWriter(data_dir / f"{name}.parquet", FileType.PARQUET).write(df)


@task()
def conformite_label_remediation(cfg: CONFORMITE_LABEL_TYPE, data_dir: Path) -> None:
    for name, (columns, labels) in cfg.items():
        # On ignore les labels numériques
        labels_str = [label for label in labels if isinstance(label, str)]

        if labels_str:
            df = DfReader(data_dir / f"{name}.parquet", FileType.PARQUET).read()
            df = label_remediation(df, columns, labels_str)
            DfWriter(data_dir / f"{name}.parquet", FileType.PARQUET).write(df)
