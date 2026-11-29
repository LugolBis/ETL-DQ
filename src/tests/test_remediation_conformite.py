import polars as pl

from orchestration.dags.cfg.conformite import (
    ADRESSE_PARIS_REGEX,
    CODE_POSTAL_REGEX,
    NOM_RUE_REGEX,
)
from remediation.conformite import text_format_remediation


class TestRemediationConformite:
    def test_clean_spaces(self):
        # La même adresse, une fois au mauvais format et une fois au bon format
        # (1re adresse de population1)
        df = pl.DataFrame(
            {
                "Adresse": [
                    "Paris,20 rue Arthur Groussier",
                    "Paris, 20 rue Arthur Groussier",
                ]
            }
        )

        df_res = text_format_remediation(
            df, ["Adresse"], ADRESSE_PARIS_REGEX, "clean_spaces"
        )

        assert df_res["Adresse"].to_list() == [
            "Paris, 20 rue Arthur Groussier",
            "Paris, 20 rue Arthur Groussier",
        ]

    def test_to_upper(self):
        # La même rue, une fois au mauvais format et une fois au bon format
        # (1re rue de iris4)
        df = pl.DataFrame({"ID_Rue": ["aguado", "AGUADO"]})

        df_res = text_format_remediation(df, ["ID_Rue"], NOM_RUE_REGEX, "to_upper")

        assert df_res["ID_Rue"].to_list() == ["AGUADO", "AGUADO"]

    def test_first_5_digits(self):
        # Le même code postal, une fois au mauvais format et une fois au bon format
        # (1er code postal de consommation1, avec un chiffre en trop)
        df = pl.DataFrame({"Code_Postal": [750100, 75010]})

        df_res = text_format_remediation(
            df, ["Code_Postal"], CODE_POSTAL_REGEX, "first_5_digits"
        )

        assert df_res["Code_Postal"].to_list() == [75010, 75010]
        # Vérifie que le type n'a pas changé
        assert df_res.schema == df.schema
