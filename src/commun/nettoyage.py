"""Fonctions de nettoyage, normalisation et enrichissement partagées (étapes C, E et F).

L'ensemble des transformations utilise exclusivement des fonctions intégrées de Spark
(exécutées directement dans la JVM via Catalyst/Tungsten, sans sérialisation Python).
La fonction `nettoyer_et_enrichir_meteo` est appelée à l'identique par :
- l'étape C (traitement par lots des données historiques Open-Meteo),
- l'étape E (traitement par micro-lots Structured Streaming des données OpenWeatherMap),
- et peut être comparée aux variantes `udf` / `pandas_udf` à l'étape F.
"""

from __future__ import annotations

from itertools import chain

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.commun.config import (
    FACTEUR_MS_VERS_KMH,
    OFFSET_KELVIN_CELSIUS,
    SEUIL_CHAUD_MIN_C,
    SEUIL_FROID_MAX_C,
    SEUILS_COHERENCE,
    WMO_CATEGORIES_FR,
)


def _expression_condition_wmo(col_code: F.Column) -> F.Column:
    """Convertit un code WMO entier en libellé français via une map native Spark."""
    mapping_expr = F.create_map(
        *list(chain.from_iterable((F.lit(k), F.lit(v)) for k, v in WMO_CATEGORIES_FR.items()))
    )
    return F.coalesce(mapping_expr[col_code], F.lit("Autre"))


def standardiser_open_meteo(df_brut: DataFrame) -> DataFrame:
    """Aligne les colonnes Open-Meteo (étape B1) sur le schéma canonique d'entrée."""
    return df_brut.select(
        F.lit("open_meteo").alias("source"),
        F.col("ville_id"),
        F.col("ville_nom"),
        F.col("lat_demandee"),
        F.col("lng_demandee"),
        F.col("lat_api"),
        F.col("lng_api"),
        F.to_timestamp(F.col("horodatage")).alias("horodatage"),
        F.col("temperature_2m").alias("temperature_brute"),
        F.col("relative_humidity_2m").alias("humidite_pct"),
        F.col("surface_pressure").alias("pression_hpa"),
        F.col("wind_speed_10m").alias("vent_vitesse_brute"),
        F.col("wind_direction_10m").alias("vent_direction_deg"),
        F.col("weather_code"),
        _expression_condition_wmo(F.col("weather_code")).alias("condition_meteo"),
        F.coalesce(F.col("unite_temperature"), F.lit("°C")).alias("unite_temperature_brute"),
        F.coalesce(F.col("unite_vent"), F.lit("km/h")).alias("unite_vent_brute"),
    )


def standardiser_openweathermap(df_brut: DataFrame) -> DataFrame:
    """Aligne les colonnes OpenWeatherMap (étape B2) sur le schéma canonique d'entrée."""
    return df_brut.select(
        F.coalesce(F.col("source"), F.lit("openweathermap")).alias("source"),
        F.col("ville_id"),
        F.col("ville_nom"),
        F.col("lat_demandee"),
        F.col("lng_demandee"),
        F.col("lat_api"),
        F.col("lng_api"),
        F.to_timestamp(F.col("horodatage_mesure")).alias("horodatage"),
        F.col("temperature").alias("temperature_brute"),
        F.col("humidite").alias("humidite_pct"),
        F.col("pression").alias("pression_hpa"),
        F.col("vent_vitesse").alias("vent_vitesse_brute"),
        F.col("vent_direction").alias("vent_direction_deg"),
        F.col("weather_code"),
        F.coalesce(F.col("description"), F.col("condition_principale"), F.lit("Inconnu")).alias(
            "condition_meteo"
        ),
        F.coalesce(F.col("unite_temperature"), F.lit("K")).alias("unite_temperature_brute"),
        F.coalesce(F.col("unite_vent"), F.lit("m/s")).alias("unite_vent_brute"),
    )


def normaliser_unites_et_categorie(df: DataFrame) -> DataFrame:
    """Normalise température (°C), vent (km/h) et calcule la catégorie thermique.

    Séparée en fonction dédiée afin de servir de référence « fonctions intégrées Spark »
    pour la variante 1 de l'étape F (comparaison Spark natif vs udf vs pandas_udf).
    """
    temp_c_expr = (
        F.when(
            F.upper(F.trim(F.col("unite_temperature_brute"))).isin("K", "KELVIN"),
            F.col("temperature_brute") - F.lit(OFFSET_KELVIN_CELSIUS),
        )
        .otherwise(F.col("temperature_brute"))
    )

    vent_kmh_expr = (
        F.when(
            F.lower(F.trim(F.col("unite_vent_brute"))).isin("m/s", "ms", "mps"),
            F.col("vent_vitesse_brute") * F.lit(FACTEUR_MS_VERS_KMH),
        )
        .otherwise(F.col("vent_vitesse_brute"))
    )

    df_norm = df.withColumn("temperature_c", F.round(temp_c_expr, 2)).withColumn(
        "vent_vitesse_kmh", F.round(vent_kmh_expr, 2)
    )

    categorie_expr = (
        F.when(F.col("temperature_c") < F.lit(SEUIL_FROID_MAX_C), F.lit("Froid"))
        .when(F.col("temperature_c") < F.lit(SEUIL_CHAUD_MIN_C), F.lit("Tempéré"))
        .otherwise(F.lit("Chaud"))
    )

    return (
        df_norm.withColumn("categorie_temperature", categorie_expr)
        .withColumn("unite_temperature", F.lit("°C"))
        .withColumn("unite_vent", F.lit("km/h"))
    )


def filtrer_valeurs_nulles(df: DataFrame) -> DataFrame:
    """Écarte les lignes incomplètes sur les champs essentiels."""
    return df.filter(
        F.col("ville_id").isNotNull()
        & F.col("horodatage").isNotNull()
        & F.col("temperature_brute").isNotNull()
        & F.col("humidite_pct").isNotNull()
        & F.col("pression_hpa").isNotNull()
        & F.col("vent_vitesse_brute").isNotNull()
    )


def filtrer_valeurs_aberrantes(df: DataFrame) -> DataFrame:
    """Écarte les valeurs physiquement incohérentes selon les seuils documentés."""
    s = SEUILS_COHERENCE
    return df.filter(
        (F.col("temperature_c").between(s["temp_min_c"], s["temp_max_c"]))
        & (F.col("humidite_pct").between(s["humidite_min_pct"], s["humidite_max_pct"]))
        & (F.col("pression_hpa").between(s["pression_min_hpa"], s["pression_max_hpa"]))
        & (F.col("vent_vitesse_kmh").between(s["vent_min_kmh"], s["vent_max_kmh"]))
        & (
            F.col("vent_direction_deg").isNull()
            | F.col("vent_direction_deg").between(s["vent_dir_min_deg"], s["vent_dir_max_deg"])
        )
    )


def nettoyer_et_enrichir_meteo(
    df_canonique: DataFrame,
    mode_streaming: bool = False,
    watermark_delai: str = "2 hours",
) -> DataFrame:
    """Fonction unique de nettoyage & enrichissement partagée entre l'étape C et l'étape E.

    Étapes appliquées :
    1. Suppression des valeurs nulles critiques.
    2. Déduplication stricte par `(ville_id, horodatage)` (avec watermark en streaming).
    3. Normalisation des unités (°C et km/h) et calcul de `categorie_temperature`.
    4. Filtrage des valeurs aberrantes selon `SEUILS_COHERENCE`.
    5. Ajout de la colonne de partitionnement `date_mesure`.
    """
    df = filtrer_valeurs_nulles(df_canonique)

    if mode_streaming:
        df = df.withWatermark("horodatage", watermark_delai).dropDuplicates(
            ["ville_id", "horodatage"]
        )
    else:
        df = df.dropDuplicates(["ville_id", "horodatage"])

    df = normaliser_unites_et_categorie(df)
    df = filtrer_valeurs_aberrantes(df)

    return df.select(
        F.col("source"),
        F.col("ville_id"),
        F.col("ville_nom"),
        F.col("lat_demandee"),
        F.col("lng_demandee"),
        F.col("lat_api"),
        F.col("lng_api"),
        F.col("horodatage"),
        F.to_date(F.col("horodatage")).alias("date_mesure"),
        F.col("temperature_c"),
        F.col("humidite_pct"),
        F.col("pression_hpa"),
        F.col("vent_vitesse_kmh"),
        F.col("vent_direction_deg"),
        F.col("weather_code"),
        F.col("condition_meteo"),
        F.col("categorie_temperature"),
        F.col("unite_temperature"),
        F.col("unite_vent"),
    )
