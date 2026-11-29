from pathlib import Path

from airflow.sdk import task

from orchestration.tasks.data_quality.conformite import CONFORMITE_FMT_TYPE
from orchestration.tasks.enums import FileType
from orchestration.tasks.models import DfReader, DfWriter
from remediation.conformite import text_format_remediation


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
