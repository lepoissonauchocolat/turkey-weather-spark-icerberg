
"""Étape F — Reproduction et comparaison des performances Spark."""

from __future__ import annotations

import argparse
import csv
import statistics
import time
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType

from src.commun.config import (
    CHEMIN_VILLES_REF,
    DIR_OPEN_METEO,
    DIR_MESURES,
)

from src.commun.schemas import (
    SCHEMA_VILLES,
    SCHEMA_OPEN_METEO,
)
from src.commun.spark_session import creer_spark_session
from src.commun.nettoyage import (
    standardiser_open_meteo,
    normaliser_unites_et_categorie,
)

# Tables dédiées aux expériences : les tables de production ne seront pas modifiées.
TABLE_BENCH_VILLES = "local.meteo.benchmark_villes"
TABLE_BENCH_METEO = "local.meteo.benchmark_meteo"
TABLE_BENCH_JOIN = "local.meteo.benchmark_jointure"

FICHIER_RESULTATS = DIR_MESURES / "mesures_etape_f.csv"

def charger_villes(spark: SparkSession) -> DataFrame:
    """Charge les 81 villes depuis le fichier de référence."""
    return (
        spark.read
        .schema(SCHEMA_VILLES)
        .option("header", True)
        .csv(str(CHEMIN_VILLES_REF))
        .dropDuplicates(["ville_id"])
    )


def charger_meteo(
    spark: SparkSession,
    annee: int | None = None,
) -> DataFrame:
    """Charge les mesures Open-Meteo pour une année ou pour toute la période."""
    df_brut = (
        spark.read
        .schema(SCHEMA_OPEN_METEO)
        .option("header", True)
        .option("recursiveFileLookup", True)
        .csv(str(DIR_OPEN_METEO))
    )

    df = standardiser_open_meteo(df_brut)

    if annee is not None:
        df = df.filter(F.year("horodatage") == annee)

    return df



def preparer_mesures(
    spark: SparkSession,
    annee: int | None = None,
) -> DataFrame:
    """Prépare les données brutes communes aux trois méthodes."""
    df = charger_meteo(spark, annee)

    # Même jeu de données d'entrée pour les trois méthodes.
    return df.dropDuplicates(["ville_id", "horodatage"])


def transformer_spark_natif(df: DataFrame) -> DataFrame:
    """Transformation avec les fonctions natives Spark."""
    return normaliser_unites_et_categorie(df)


def transformer_python_udf(df: DataFrame) -> DataFrame:
    """Transformation avec une UDF Python classique."""

    def convertir_temperature(temp, unite):
        if temp is None:
            return None
        if unite and unite.strip().upper() in ("K", "KELVIN"):
            return round(temp - 273.15, 2)
        return round(temp, 2)

    def convertir_vent(vent, unite):
        if vent is None:
            return None
        if unite and unite.strip().lower() in ("m/s", "ms", "mps"):
            return round(vent * 3.6, 2)
        return round(vent, 2)

    temperature_udf = F.udf(convertir_temperature, DoubleType())
    vent_udf = F.udf(convertir_vent, DoubleType())

    df = (
        df.withColumn(
            "temperature_c",
            temperature_udf("temperature_brute", "unite_temperature_brute"),
        )
        .withColumn(
            "vent_vitesse_kmh",
            vent_udf("vent_vitesse_brute", "unite_vent_brute"),
        )
    )

    return ajouter_categories(df)


def transformer_pandas_udf(df: DataFrame) -> DataFrame:
    """Transformation avec des Pandas UDF."""

    from pyspark.sql.functions import pandas_udf

    @pandas_udf(DoubleType())
    def convertir_temperature(temp: pd.Series, unite: pd.Series) -> pd.Series:
        resultat = temp.copy()
        masque = unite.str.strip().str.upper().isin(["K", "KELVIN"])
        resultat.loc[masque] = resultat.loc[masque] - 273.15
        return resultat.round(2)

    @pandas_udf(DoubleType())
    def convertir_vent(vent: pd.Series, unite: pd.Series) -> pd.Series:
        resultat = vent.copy()
        masque = unite.str.strip().str.lower().isin(["m/s", "ms", "mps"])
        resultat.loc[masque] = resultat.loc[masque] * 3.6
        return resultat.round(2)

    df = (
        df.withColumn(
            "temperature_c",
            convertir_temperature("temperature_brute", "unite_temperature_brute"),
        )
        .withColumn(
            "vent_vitesse_kmh",
            convertir_vent("vent_vitesse_brute", "unite_vent_brute"),
        )
    )

    return ajouter_categories(df)


def ajouter_categories(df: DataFrame) -> DataFrame:
    """Ajoute la catégorie thermique et les unités normalisées."""
    return (
        df.withColumn(
            "categorie_temperature",
            F.when(F.col("temperature_c") < 10, "Froid")
            .when(F.col("temperature_c") < 25, "Tempéré")
            .otherwise("Chaud"),
        )
        .withColumn("unite_temperature", F.lit("°C"))
        .withColumn("unite_vent", F.lit("km/h"))
    )


def obtenir_gc_time_ms(spark: SparkSession) -> int:
    """Retourne le temps total de GC de la JVM en millisecondes."""
    beans = (
        spark.sparkContext._jvm
        .java.lang.management.ManagementFactory
        .getGarbageCollectorMXBeans()
    )

    total = 0
    for i in range(beans.size()):
        temps = beans.get(i).getCollectionTime()
        if temps > 0:
            total += temps

    return total


def mesurer_execution(fonction, *args) -> tuple[float, int]:
    """Mesure le temps réel en forçant le calcul des colonnes transformées."""
    debut = time.perf_counter()

    resultat = fonction(*args)

    # Les sommes obligent Spark à calculer les deux transformations.
    resume = resultat.agg(
        F.count("*").alias("nombre_lignes"),
        F.sum("temperature_c").alias("somme_temperature"),
        F.sum("vent_vitesse_kmh").alias("somme_vent"),
    ).collect()

    nombre_lignes = resume[0]["nombre_lignes"]
    duree = time.perf_counter() - debut

    return duree, nombre_lignes


def calculer_statistiques(durees: list[float]) -> tuple[float, float]:
    """Retourne la première durée et la médiane des répétitions."""
    premiere_execution = durees[0]
    mediane = statistics.median(durees)

    return premiere_execution, mediane



def calculer_statistiques(durees: list[float]) -> tuple[float, float]:
    """Retourne la première durée et la médiane des cinq répétitions."""
    premiere_execution = durees[0]
    mediane = statistics.median(durees)

    return premiere_execution, mediane


def enregistrer_resultats(lignes: list[dict]) -> None:
    """Ajoute les résultats au fichier CSV sans effacer les expériences précédentes."""

    FICHIER_RESULTATS.parent.mkdir(parents=True, exist_ok=True)

    colonnes = [
        "tache",
        "variante",
        "volume",
        "premiere_execution_s",
        "mediane_5_executions_s",
        "gc_time_s",
    ]

    fichier_existe = FICHIER_RESULTATS.exists()

    with open(FICHIER_RESULTATS, "a", newline="", encoding="utf-8") as fichier:
        writer = csv.DictWriter(fichier, fieldnames=colonnes)

        if not fichier_existe:
            writer.writeheader()

        writer.writerows(lignes)

    print(f"\nRésultats enregistrés : {FICHIER_RESULTATS}")


def executer_benchmark_transformations(
    spark: SparkSession,
) -> list[dict]:
    """Compare Spark natif, Python UDF et Pandas UDF sur les données 2024."""

    print("\n========== F.1 : COMPARAISON DES TRANSFORMATIONS ==========")

    # Un seul jeu de données commun aux trois méthodes.
    df_brut = preparer_mesures(spark, annee=2024).cache()

    nombre = df_brut.count()
    print(f"Nombre de mesures utilisées : {nombre}")

    methodes = [
        ("Spark natif", transformer_spark_natif),
        ("Python UDF", transformer_python_udf),
        ("Pandas UDF", transformer_pandas_udf),
    ]

    resultats = []

    for nom, methode in methodes:
        print(f"\n--- Méthode : {nom} ---")
        durees = []
        gc_durees = []

        for repetition in range(1, 6):
            gc_avant = obtenir_gc_time_ms(spark)
            duree, lignes = mesurer_execution(methode, df_brut)
            gc_apres = obtenir_gc_time_ms(spark)

            durees.append(duree)
            gc_durees.append(max(0, gc_apres - gc_avant) / 1000)

            print(
                f"Exécution {repetition}/5 : "
                f"{duree:.3f} s | {lignes} lignes | "
                f"GC : {gc_durees[-1]:.3f} s"
            )

        premiere, mediane = calculer_statistiques(durees)
        gc_mediane = statistics.median(gc_durees)

        resultats.append({
            "tache": "F1",
            "variante": nom,
            "volume": "2024",
            "premiere_execution_s": round(premiere, 3),
            "mediane_5_executions_s": round(mediane, 3),
            "gc_time_s": round(gc_mediane, 3),
        })

        print(f"Première exécution : {premiere:.3f} s")
        print(f"Médiane des 5 exécutions : {mediane:.3f} s")

    df_brut.unpersist()

    enregistrer_resultats(resultats)

    return resultats


def executer_benchmark_broadcast(
    spark: SparkSession,
    annee: int | None = 2024,
) -> list[dict]:
    """Compare une jointure avec et sans broadcast, écriture Iceberg incluse."""

    print("\n========== F.2 : COMPARAISON BROADCAST ==========")

    df_villes = charger_villes(spark).cache()
    df_meteo = preparer_mesures(spark, annee).cache()

    df_villes.count()
    nombre = df_meteo.count()
    print(f"Nombre de mesures : {nombre}")

    resultats = []
    seuil_initial = spark.conf.get(
        "spark.sql.autoBroadcastJoinThreshold", "10485760"
    )

    try:
        # Désactive le broadcast automatique pour garantir une vraie comparaison.
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

        for nom, utiliser_broadcast in [
            ("Sans broadcast", False),
            ("Avec broadcast", True),
        ]:
            print(f"\n--- {nom} ---")
            durees = []
            gc_durees = []

            for repetition in range(1, 6):
                gc_avant = obtenir_gc_time_ms(spark)
                debut = time.perf_counter()

                if utiliser_broadcast:
                    df_joint = df_meteo.join(
                        F.broadcast(df_villes),
                        on="ville_id",
                        how="inner",
                    )
                else:
                    df_joint = df_meteo.join(
                        df_villes,
                        on="ville_id",
                        how="inner",
                    )

                # L'écriture Iceberg déclenche réellement la jointure.
                df_joint.writeTo(TABLE_BENCH_JOIN).createOrReplace()

                duree = time.perf_counter() - debut
                gc_apres = obtenir_gc_time_ms(spark)

                durees.append(duree)
                gc_durees.append(max(0, gc_apres - gc_avant) / 1000)

                print(
                    f"Exécution {repetition}/5 : {duree:.3f} s | "
                    f"GC : {gc_durees[-1]:.3f} s"
                )

            premiere, mediane = calculer_statistiques(durees)
            gc_mediane = statistics.median(gc_durees)

            resultats.append({
                "tache": "F2",
                "variante": nom,
                "volume": str(annee) if annee else "2020-2024",
                "premiere_execution_s": round(premiere, 3),
                "mediane_5_executions_s": round(mediane, 3),
                "gc_time_s": round(gc_mediane, 3),
            })

    finally:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", seuil_initial)
        df_villes.unpersist()
        df_meteo.unpersist()

    enregistrer_resultats(resultats)

    return resultats


def mesurer_ecriture(fonction) -> float:
    """Mesure une opération complète de lecture, transformation et écriture."""
    debut = time.perf_counter()
    fonction()
    return time.perf_counter() - debut


def executer_cinq_fois(nom: str, fonction) -> list[float]:
    """Exécute une tâche cinq fois et affiche les durées."""
    durees = []

    print(f"\n--- {nom} ---")

    for repetition in range(1, 6):
        duree = mesurer_ecriture(fonction)
        durees.append(duree)
        print(f"Exécution {repetition}/5 : {duree:.3f} s")

    return durees


def executer_benchmark_volume(spark: SparkSession) -> list[dict]:
    """Compare les trois tâches sur 2024 et sur 2020-2024."""

    print("\n========== F.3 : COMPARAISON DES VOLUMES ==========")

    resultats = []

    volumes = [
        (2024, "2024"),
        (None, "2020-2024"),
    ]

    for annee, nom_volume in volumes:
        print(f"\n\n========== VOLUME : {nom_volume} ==========")

        # T1 : chargement et écriture des villes
        def tache_1():
            df_villes = charger_villes(spark)
            df_villes.writeTo(TABLE_BENCH_VILLES).createOrReplace()

        durees = executer_cinq_fois("T1 - Chargement des villes", tache_1)
        premiere, mediane = calculer_statistiques(durees)

        resultats.append({
            "tache": "T1",
            "variante": "Chargement des villes",
            "volume": nom_volume,
            "premiere_execution_s": round(premiere, 3),
            "mediane_5_executions_s": round(mediane, 3),
            "gc_time_s": "",
        })

        # T2 : chargement, normalisation et écriture des mesures
        def tache_2():
            df = preparer_mesures(spark, annee)
            df = normaliser_unites_et_categorie(df)
            df = df.withColumn("date_mesure", F.to_date("horodatage"))

            df.writeTo(TABLE_BENCH_METEO).createOrReplace()

        durees = executer_cinq_fois("T2 - Chargement des mesures", tache_2)
        premiere, mediane = calculer_statistiques(durees)

        resultats.append({
            "tache": "T2",
            "variante": "Chargement des mesures",
            "volume": nom_volume,
            "premiere_execution_s": round(premiere, 3),
            "mediane_5_executions_s": round(mediane, 3),
            "gc_time_s": "",
        })

        # T3 : jointure des deux tables Iceberg et écriture du résultat
        def tache_3():
            df_villes = spark.table(TABLE_BENCH_VILLES)
            df_meteo = spark.table(TABLE_BENCH_METEO)

            df_joint = df_meteo.join(
                df_villes,
                on="ville_id",
                how="inner",
            )

            df_joint.writeTo(TABLE_BENCH_JOIN).createOrReplace()

        durees = executer_cinq_fois("T3 - Jointure et écriture", tache_3)
        premiere, mediane = calculer_statistiques(durees)

        resultats.append({
            "tache": "T3",
            "variante": "Jointure sans broadcast",
            "volume": nom_volume,
            "premiere_execution_s": round(premiere, 3),
            "mediane_5_executions_s": round(mediane, 3),
            "gc_time_s": "",
        })

    enregistrer_resultats(resultats)

    return resultats

def main():
    parser = argparse.ArgumentParser(
        description="Benchmark des performances Spark - Étape F"
    )

    parser.add_argument(
        "--experience",
        choices=["F1", "F2", "F3", "TOUT"],
        default="TOUT",
        help="Expérience à exécuter",
    )

    args = parser.parse_args()

    spark = creer_spark_session(
        app_name="Benchmark_Etape_F"
    )

    try:
        if args.experience in ("F1", "TOUT"):
            executer_benchmark_transformations(spark)

        if args.experience in ("F2", "TOUT"):
            executer_benchmark_broadcast(spark, annee=2024)

        if args.experience in ("F3", "TOUT"):
            executer_benchmark_volume(spark)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
