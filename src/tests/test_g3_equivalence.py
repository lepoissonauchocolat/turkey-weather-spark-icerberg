import numpy as np
import pandas as pd

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType
from pyspark.sql.functions import pandas_udf, udf

from src.commun.spark_session import creer_spark_session
from src.commun.config import (
    OFFSET_KELVIN_CELSIUS,
    FACTEUR_MS_VERS_KMH,
    SEUIL_FROID_MAX_C,
    SEUIL_CHAUD_MIN_C,
)
from src.commun.nettoyage import normaliser_unites_et_categorie


# 1. Python UDF
@udf(DoubleType())
def python_temperature(value, unit):
    if unit and unit.strip().upper() in ("K", "KELVIN"):
        value -= OFFSET_KELVIN_CELSIUS
    return round(value, 2)


@udf(DoubleType())
def python_vent(value, unit):
    if unit and unit.strip().lower() in ("m/s", "ms", "mps"):
        value *= FACTEUR_MS_VERS_KMH
    return round(value, 2)


@udf(StringType())
def python_categorie(temp):
    if temp < SEUIL_FROID_MAX_C:
        return "Froid"
    elif temp < SEUIL_CHAUD_MIN_C:
        return "Tempéré"
    return "Chaud"


# 2. Pandas UDF

@pandas_udf(DoubleType())
def pandas_temperature(values, units):
    kelvin = units.str.strip().str.upper().isin(["K", "KELVIN"])
    result = np.where(kelvin, values - OFFSET_KELVIN_CELSIUS, values)
    return pd.Series(np.round(result, 2), index=values.index)


@pandas_udf(DoubleType())
def pandas_vent(values, units):
    ms = units.str.strip().str.lower().isin(["m/s", "ms", "mps"])
    result = np.where(ms, values * FACTEUR_MS_VERS_KMH, values)
    return pd.Series(np.round(result, 2), index=values.index)


@pandas_udf(StringType())
def pandas_categorie(temp):
    result = np.select(
        [temp < SEUIL_FROID_MAX_C, temp < SEUIL_CHAUD_MIN_C],
        ["Froid", "Tempéré"],
        default="Chaud",
    )
    return pd.Series(result, index=temp.index)



def main():
    spark = creer_spark_session("verification_G3")

    donnees = [
        (1, 5.0, "°C", 2.0, "km/h"),
        (2, 283.14, "K", 2.5, "m/s"),
        (3, 10.0, "°C", 10.0, "km/h"),
        (4, 298.14, "K", 5.0, "m/s"),
        (5, 24.99, "°C", 12.0, "km/h"),
        (6, 298.15, "K", 3.0, "m/s"),
        (7, 30.0, "°C", 4.0, "m/s"),
    ]

    colonnes = [
        "id",
        "temperature_brute",
        "unite_temperature_brute",
        "vent_vitesse_brute",
        "unite_vent_brute",
    ]

    df = spark.createDataFrame(donnees, colonnes)

    # Méthode 1 : fonctions natives Spark
    natif = normaliser_unites_et_categorie(df).select(
        "id", "temperature_c", "vent_vitesse_kmh", "categorie_temperature"
    )

    # Méthode 2 : Python UDF
    python = (
        df.withColumn(
            "temperature_c",
            python_temperature("temperature_brute", "unite_temperature_brute"),
        )
        .withColumn(
            "vent_vitesse_kmh",
            python_vent("vent_vitesse_brute", "unite_vent_brute"),
        )
        .withColumn("categorie_temperature", python_categorie("temperature_c"))
        .select("id", "temperature_c", "vent_vitesse_kmh", "categorie_temperature")
    )

    # Méthode 3 : Pandas UDF
    pandas = (
        df.withColumn(
            "temperature_c",
            pandas_temperature("temperature_brute", "unite_temperature_brute"),
        )
        .withColumn(
            "vent_vitesse_kmh",
            pandas_vent("vent_vitesse_brute", "unite_vent_brute"),
        )
        .withColumn("categorie_temperature", pandas_categorie("temperature_c"))
        .select("id", "temperature_c", "vent_vitesse_kmh", "categorie_temperature")
    )

    # Comparaison exacte dans les deux sens
    diff_python = natif.exceptAll(python).count() + python.exceptAll(natif).count()
    diff_pandas = natif.exceptAll(pandas).count() + pandas.exceptAll(natif).count()

    print("\n--- Résultats des trois méthodes ---")
    natif.orderBy("id").show(truncate=False)

    print("Différences Spark natif / Python UDF :", diff_python)
    print("Différences Spark natif / Pandas UDF :", diff_pandas)

    if diff_python == 0 and diff_pandas == 0:
        print("\nSUCCÈS : les trois méthodes produisent exactement les mêmes résultats.")
    else:
        print("\nÉCHEC : des différences ont été détectées.")

    spark.stop()


if __name__ == "__main__":
    main()
