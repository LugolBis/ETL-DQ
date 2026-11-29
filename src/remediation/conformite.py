import re

import Levenshtein
import polars as pl
from polars import DataFrame


def clean_spaces(expr: pl.Expr) -> pl.Expr:
    # Retire les espaces en trop et ajoute un espace après chaque virgule pour s'aligner avec les données initiales
    return (
        expr.str.strip_chars()
        .str.replace_all(r"\s+", " ")
        .str.replace_all(r",(\S)", ", $1")
    )


def to_upper(expr: pl.Expr) -> pl.Expr:
    # Met tout en majuscules
    return expr.str.to_uppercase()


def first_5_digits(expr: pl.Expr) -> pl.Expr:
    # Garde seulement les 5 premiers chiffres
    return expr.str.extract(r"^(\d{5})")


TRANSFORMATIONS = {
    "clean_spaces": clean_spaces,
    "to_upper": to_upper,
    "first_5_digits": first_5_digits,
}


def text_format_remediation(
    df: DataFrame, columns: list[str], regex: str, transformation: str
) -> DataFrame:
    """
    Applique `transformation` aux valeurs de `columns` qui ne respectent pas le regex.
    On ne modifie pas les autres valeurs.
    """
    fn_transformation = TRANSFORMATIONS[transformation]

    return df.with_columns(
        pl.when(pl.col(c).cast(pl.String).str.contains(regex).not_())
        .then(fn_transformation(pl.col(c).cast(pl.String)))
        .otherwise(pl.col(c).cast(pl.String))
        .cast(df.schema[c])
        .alias(c)
        for c in columns
    )


def words(text: str) -> list[str]:
    # Découpe en mots (minuscules) et ignore les mots de moins de 3 lettres comme "et", jugés parasites
    return [w for w in re.split(r"[\s/,]+", text.lower()) if len(w) > 2]


def closest_label(value: str, labels: list[str], seuil: float) -> str:
    """
    Renvoie le libellé de `labels` le plus proche de `value`.
    Si aucun libellé n'atteint `seuil`, renvoie `value` sans la modifier.
    """
    for label in labels:
        if value.lower() == label.lower():
            return label

    scores = {
        label: max(
            (Levenshtein.ratio(a, b) for a in words(value) for b in words(label)),
            default=0,
        )
        for label in labels
    }
    best = max(scores, key=scores.__getitem__)

    return best if scores[best] >= seuil else value


def label_remediation(
    df: DataFrame, columns: list[str], labels: list[str], seuil: float = 0.8
) -> DataFrame:
    """
    Remplace les valeurs de `columns` qui ne sont pas dans `labels` par le libellé le plus proche.
    On ne modifie pas les autres valeurs.
    """
    return df.with_columns(
        pl.when(pl.col(c).is_in(labels).not_())
        .then(
            pl.col(c).map_elements(
                lambda v: closest_label(v, labels, seuil), return_dtype=pl.String
            )
        )
        .otherwise(pl.col(c))
        .alias(c)
        for c in columns
    )
