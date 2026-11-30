from collections.abc import Mapping, Sequence
from datetime import datetime
from zoneinfo import ZoneInfo

import polars as pl
from polars import DataFrame

# Valeur de `column_name` pour une opération qui porte sur les lignes entières (ex. suppression de doublons)
ALL_COLUMNS = "*"

JOURNAL_SCHEMA = {
    "source": pl.String,
    "facette": pl.String,
    "column_name": pl.String,
    "operation": pl.String,
    "nb_modifiees": pl.Int64,
    "nb_total": pl.Int64,
    "timestamp": pl.Datetime("us", "UTC"),
}


def count_changes(
    before: DataFrame, after: DataFrame, columns: Sequence[str]
) -> dict[str, int]:
    """
    Compte, pour chaque colonne de `columns`, le nombre de valeurs différentes entre `before` et `after`.
    Un `Null` devenu une valeur (ou l'inverse) compte comme une modification.
    Suppose que `before` et `after` ont les mêmes lignes dans le même ordre.
    """
    if before.height != after.height:
        raise ValueError(
            f"`before` et `after` doivent avoir le même nombre de lignes ({before.height} != {after.height})"
        )

    return {
        c: int(
            before[c].cast(pl.String).ne_missing(after[c].cast(pl.String)).sum()
        )
        for c in columns
    }


def journal_entries(
    source: str,
    facette: str,
    operation: str,
    changes: Mapping[str, int],
    nb_total: int,
    timestamp: datetime | None = None,
) -> DataFrame:
    """
    Construit les lignes du journal de remédiation : une par colonne de `changes`.

    Args:
        changes: nombre de valeurs modifiées par colonne (voir `count_changes`).
            Pour une opération sur des lignes entières, utiliser `{ALL_COLUMNS: nb_lignes_supprimees}`.
        nb_total: nombre de lignes de la relation avant l'opération.
    """
    timestamp = timestamp or datetime.now(ZoneInfo("UTC"))

    return DataFrame(
        {
            "source": [source] * len(changes),
            "facette": [facette] * len(changes),
            "column_name": list(changes.keys()),
            "operation": [operation] * len(changes),
            "nb_modifiees": list(changes.values()),
            "nb_total": [nb_total] * len(changes),
            "timestamp": [timestamp] * len(changes),
        },
        schema=JOURNAL_SCHEMA,
    )
