"""Schémas explicites PySpark (StructType) pour toutes les sources de données.

Contrairement à l'article (qui utilisait `inferSchema=True`), l'utilisation de schémas
explicites évite une double lecture des fichiers, garantit la rigueur des types et est
obligatoire pour Spark Structured Streaming (étape E).
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# Table de référence des 81 chefs-lieux de provinces turques
SCHEMA_VILLES = StructType(
    [
        StructField("ville_id", IntegerType(), nullable=False),
        StructField("nom", StringType(), nullable=False),
        StructField("nom_ascii", StringType(), nullable=False),
        StructField("latitude", DoubleType(), nullable=False),
        StructField("longitude", DoubleType(), nullable=False),
        StructField("region", StringType(), nullable=False),
        StructField("population", LongType(), nullable=False),
        StructField("est_cotiere", BooleanType(), nullable=False),
    ]
)

# Fichiers CSV produits à l'étape B1 (Open-Meteo Historical Weather API)
SCHEMA_OPEN_METEO = StructType(
    [
        StructField("ville_id", IntegerType(), nullable=True),
        StructField("ville_nom", StringType(), nullable=True),
        StructField("lat_demandee", DoubleType(), nullable=True),
        StructField("lng_demandee", DoubleType(), nullable=True),
        StructField("lat_api", DoubleType(), nullable=True),
        StructField("lng_api", DoubleType(), nullable=True),
        StructField("horodatage", StringType(), nullable=True),
        StructField("temperature_2m", DoubleType(), nullable=True),
        StructField("relative_humidity_2m", DoubleType(), nullable=True),
        StructField("surface_pressure", DoubleType(), nullable=True),
        StructField("wind_speed_10m", DoubleType(), nullable=True),
        StructField("wind_direction_10m", DoubleType(), nullable=True),
        StructField("weather_code", IntegerType(), nullable=True),
        StructField("unite_temperature", StringType(), nullable=True),
        StructField("unite_vent", StringType(), nullable=True),
    ]
)

# Fichiers JSON produits à l'étape B2 (OpenWeatherMap /data/2.5/weather)
SCHEMA_OPENWEATHERMAP = StructType(
    [
        StructField("source", StringType(), nullable=True),
        StructField("ville_id", IntegerType(), nullable=True),
        StructField("ville_nom", StringType(), nullable=True),
        StructField("ville_nom_ascii", StringType(), nullable=True),
        StructField("lat_demandee", DoubleType(), nullable=True),
        StructField("lng_demandee", DoubleType(), nullable=True),
        StructField("lat_api", DoubleType(), nullable=True),
        StructField("lng_api", DoubleType(), nullable=True),
        StructField("temperature", DoubleType(), nullable=True),
        StructField("temperature_min", DoubleType(), nullable=True),
        StructField("temperature_max", DoubleType(), nullable=True),
        StructField("humidite", DoubleType(), nullable=True),
        StructField("pression", DoubleType(), nullable=True),
        StructField("vent_vitesse", DoubleType(), nullable=True),
        StructField("vent_direction", DoubleType(), nullable=True),
        StructField("description", StringType(), nullable=True),
        StructField("condition_principale", StringType(), nullable=True),
        StructField("weather_code", IntegerType(), nullable=True),
        StructField("horodatage_mesure_epoch", LongType(), nullable=True),
        StructField("horodatage_mesure", StringType(), nullable=True),
        StructField("horodatage_collecte", StringType(), nullable=True),
        StructField("unite_temperature", StringType(), nullable=True),
        StructField("unite_vent", StringType(), nullable=True),
    ]
)
