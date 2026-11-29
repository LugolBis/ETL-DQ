from orchestration.dags.cfg.conformite import (
    ADRESSE_EVRY_REGEX,
    ADRESSE_PARIS_REGEX,
    CODE_POSTAL_REGEX,
    NOM_RUE_REGEX,
)

# regex -> transformation
CONFORMITE_FMT_REM_CFG = {
    ADRESSE_PARIS_REGEX: "clean_spaces",
    ADRESSE_EVRY_REGEX: "clean_spaces",
    NOM_RUE_REGEX : "to_upper",
    CODE_POSTAL_REGEX: 'first_5_digits'
}
