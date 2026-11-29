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
