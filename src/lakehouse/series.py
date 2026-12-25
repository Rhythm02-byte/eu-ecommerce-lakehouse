"""The nine indicators in the gold layer, and where each one comes from in Eurostat.

Same definitions as `eu-ecommerce-market`, so the two projects can be compared row by row.
A series is picked out of a dataset by fixing every dimension except country and year.
"""
from dataclasses import dataclass

# 10 or more persons employed, all surveyed sectors except finance
ENTERPRISES = {"freq": "A", "size_emp": "GE10", "nace_r2": "C10-S951_X_K"}
# Everyone aged 16 to 74
INDIVIDUALS = {"freq": "A", "ind_type": "IND_TOTAL"}

EU27 = [
    "AT", "BE", "BG", "CY", "CZ", "DE", "DK", "EE", "EL", "ES", "FI", "FR", "HR", "HU",
    "IE", "IT", "LT", "LU", "LV", "MT", "NL", "PL", "PT", "RO", "SE", "SI", "SK",
]
EU27_AVERAGE = "EU27_2020"
GEOS = EU27 + [EU27_AVERAGE]


@dataclass(frozen=True)
class Series:
    key: str
    label: str
    side: str
    unit: str
    dataset: str
    filters: dict


def _ent(key, label, unit, dataset, indic, unit_code):
    return Series(key, label, "business", unit, dataset,
                  {**ENTERPRISES, "indic_is": indic, "unit": unit_code})


def _ind(key, label, unit, dataset, indic, unit_code):
    return Series(key, label, "consumer", unit, dataset,
                  {**INDIVIDUALS, "indic_is": indic, "unit": unit_code})


_SHOPPERS = "% of online shoppers (last 3 months)"
_BOUGHT = "Individuals who bought online in the last 12 months"

SERIES = [
    _ent("ent_esales", "Enterprises with e-commerce sales", "% of enterprises",
         "isoc_ec_esels", "E_AESELL", "PC_ENT"),
    _ent("ent_eturnover", "E-commerce sales as a share of enterprise turnover", "% of turnover",
         "isoc_ec_evals", "E_ETURN", "PC_TURN"),
    _ent("ent_websales_other_eu", "Enterprises with web sales to other EU countries", "% of enterprises",
         "isoc_ec_esels", "E_AWSEU", "PC_ENT"),
    _ent("ent_websales_world", "Enterprises with web sales to the rest of the world", "% of enterprises",
         "isoc_ec_esels", "E_AWSWW", "PC_ENT"),
    # The household survey changed in 2020, so this indicator is split over two datasets with one key.
    _ind("ind_bought_12m", _BOUGHT, "% of individuals", "isoc_ec_ibuy", "I_BLT12", "PC_IND"),
    _ind("ind_bought_12m", _BOUGHT, "% of individuals", "isoc_ec_ib20", "I_BLT12", "PC_IND"),
    _ind("ind_buy_national", "Online shoppers buying from national sellers", _SHOPPERS,
         "isoc_ec_ibos", "I_BPG_DOM", "PC_IND_BUY3"),
    _ind("ind_buy_foreign", "Online shoppers buying from any foreign seller (EU or non-EU)", _SHOPPERS,
         "isoc_ec_ibos", "I_BPG_FOR", "PC_IND_BUY3"),
    _ind("ind_buy_other_eu", "Online shoppers buying from sellers in other EU countries", _SHOPPERS,
         "isoc_ec_ibos", "I_BPG_EU", "PC_IND_BUY3"),
    _ind("ind_buy_non_eu", "Online shoppers buying from sellers outside the EU", _SHOPPERS,
         "isoc_ec_ibos", "I_BPG_WRLD", "PC_IND_BUY3"),
]

DATASETS = sorted({s.dataset for s in SERIES})
