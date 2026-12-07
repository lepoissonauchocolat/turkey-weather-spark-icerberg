"""Étape E — Traitement par micro-lots avec Spark Structured Streaming et Apache Iceberg.

Lit en continu les fichiers JSON déposés dans `flux/entree/` (étape B2) avec un
schéma explicite (`SCHEMA_OPENWEATHERMAP`), applique exactement la même fonction de
nettoyage qu'à l'étape C (`nettoyer_et_enrichir_meteo`), calcule par ville et par
fenêtre d'une heure la température moyenne et l'humidité moyenne, et met à jour la
table Apache Iceberg `local.meteo.meteo_temps_reel` à chaque micro-lot.

Garantie « exactly-once » (reprise sur arrêt sans perte ni doublon) :
1. Point de reprise Structured Streaming dans `flux/checkpoint/` (journal WAL des
   fichiers déjà ingérés).
2. Table tampon dédupliquée `local.meteo.meteo_temps_reel_mesures` alimentée par
   `MERGE INTO` sur `(ville_id, horodatage)` : même si l'API renvoie deux fois le
   même horodatage `dt` ou si un micro-lot est rejoué après un arrêt brutal, aucune
   mesure n'est jamais comptée deux fois.
3. Agrégation par fenêtre d'une heure recalculée exactement sur les fenêtres touchées
   et appliquée par `MERGE INTO` dans `local.meteo.meteo_temps_reel` sur la clé
   `(ville_id, fenetre_debut, fenetre_fin)`.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.commun.config import (
    DIR_FLUX_CHECKPOINT,
    DIR_FLUX_ENTREE,
    ICEBERG_CATALOG,
    ICEBERG_NAMESPACE,
    TABLE_METEO_TEMPS_REEL,
)
from src.commun.nettoyage import nettoyer_et_enrichir_meteo, standardiser_openweathermap
from src.commun.schemas import SCHEMA_OPENWEATHERMAP
from src.commun.spark_session import creer_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("pipeline_streaming")

TABLE_MESURES_STREAM = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.meteo_temps_reel_mesures"


def initialiser_tables_streaming(spark: SparkSession) -> None:
    """Crée les tables Iceberg temps réel si elles n'existent pas encore."""
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {TABLE_MESURES_STREAM} (
            source STRING,
            ville_id INT,
            ville_nom STRING,
            lat_demandee DOUBLE,
            lng_demandee DOUBLE,
            lat_api DOUBLE,
            lng_api DOUBLE,
            horodatage TIMESTAMP,
            date_mesure DATE,
            temperature_c DOUBLE,
            humidite_pct DOUBLE,
            pression_hpa DOUBLE,
            vent_vitesse_kmh DOUBLE,
            vent_direction_deg DOUBLE,
            weather_code INT,
            condition_meteo STRING,
            categorie_temperature STRING,
            unite_temperature STRING,
            unite_vent STRING
        )
        USING iceberg
        PARTITIONED BY (date_mesure)
        """
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {TABLE_METEO_TEMPS_REEL} (
            ville_id INT,
            ville_nom STRING,
            fenetre_debut TIMESTAMP,
            fenetre_fin TIMESTAMP,
            date_mesure DATE,
            temperature_moy_c DOUBLE,
            humidite_moy_pct DOUBLE,
            vent_moy_kmh DOUBLE,
            nb_mesures BIGINT,
            unite_temperature STRING,
            unite_vent STRING,
            derniere_mise_a_jour TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (date_mesure)
        """
    )


def traiter_micro_lot(batch_df: DataFrame, batch_id: int) -> None:
    """Traite un micro-lot : nettoyage identique à l'étape C + MERGE idempotent Iceberg."""
    if batch_df.isEmpty():
        logger.info("[Micro-lot %d] Aucun nouvel enregistrement.", batch_id)
        return

    spark = batch_df.sparkSession

    # 1. Application de la MÊME fonction de nettoyage qu'à l'étape C
    df_canon = standardiser_openweathermap(batch_df)
    df_propre = nettoyer_et_enrichir_meteo(df_canon, mode_streaming=False)

    df_propre = df_propre.persist()
    vue_mesures = f"tmp_stream_mesures_{batch_id}"
    vue_fenetres = f"tmp_fenetres_touchees_{batch_id}"
    vue_agg = f"tmp_stream_agg_{batch_id}"
    try:
        nb_propres = df_propre.count()
        if nb_propres == 0:
            logger.info("[Micro-lot %d] 0 mesure valide après nettoyage.", batch_id)
            return

        # 2. MERGE idempotent des mesures individuelles dédupliquées sur (ville_id, horodatage)
        df_propre.createOrReplaceTempView(vue_mesures)
        spark.sql(
            f"""
            MERGE INTO {TABLE_MESURES_STREAM} AS cible
            USING {vue_mesures} AS src
            ON cible.ville_id = src.ville_id AND cible.horodatage = src.horodatage
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        spark.sql(f"REFRESH TABLE {TABLE_MESURES_STREAM}")

        # 3. Recalcul exact par ville et par fenêtre d'une heure pour les fenêtres touchées
        fenetres_touchees = (
            df_propre.select(
                F.col("ville_id"),
                F.window(F.col("horodatage"), "1 hour").alias("fenetre"),
            )
            .select(
                F.col("ville_id"),
                F.col("fenetre.start").alias("fenetre_debut"),
                F.col("fenetre.end").alias("fenetre_fin"),
            )
            .distinct()
        )
        fenetres_touchees.createOrReplaceTempView(vue_fenetres)

        df_agregat = spark.sql(
            f"""
            SELECT
                m.ville_id,
                FIRST(m.ville_nom) AS ville_nom,
                f.fenetre_debut,
                f.fenetre_fin,
                TO_DATE(f.fenetre_debut) AS date_mesure,
                ROUND(AVG(m.temperature_c), 2) AS temperature_moy_c,
                ROUND(AVG(m.humidite_pct), 2) AS humidite_moy_pct,
                ROUND(AVG(m.vent_vitesse_kmh), 2) AS vent_moy_kmh,
                COUNT(*) AS nb_mesures,
                '°C' AS unite_temperature,
                'km/h' AS unite_vent,
                CURRENT_TIMESTAMP() AS derniere_mise_a_jour
            FROM {TABLE_MESURES_STREAM} m
            INNER JOIN {vue_fenetres} f
                ON m.ville_id = f.ville_id
                AND m.horodatage >= f.fenetre_debut
                AND m.horodatage < f.fenetre_fin
            GROUP BY m.ville_id, f.fenetre_debut, f.fenetre_fin
            """
        )

        df_agregat.createOrReplaceTempView(vue_agg)

        # 4. MERGE idempotent dans `local.meteo.meteo_temps_reel`
        spark.sql(
            f"""
            MERGE INTO {TABLE_METEO_TEMPS_REEL} AS cible
            USING {vue_agg} AS src
            ON cible.ville_id = src.ville_id
               AND cible.fenetre_debut = src.fenetre_debut
               AND cible.fenetre_fin = src.fenetre_fin
            WHEN MATCHED THEN UPDATE SET
                cible.ville_nom = src.ville_nom,
                cible.date_mesure = src.date_mesure,
                cible.temperature_moy_c = src.temperature_moy_c,
                cible.humidite_moy_pct = src.humidite_moy_pct,
                cible.vent_moy_kmh = src.vent_moy_kmh,
                cible.nb_mesures = src.nb_mesures,
                cible.unite_temperature = src.unite_temperature,
                cible.unite_vent = src.unite_vent,
                cible.derniere_mise_a_jour = src.derniere_mise_a_jour
            WHEN NOT MATCHED THEN INSERT *
            """
        )

        nb_fenetres = df_agregat.count()
        logger.info(
            "[Micro-lot %d] Traité : %d mesure(s) nettoyée(s) -> %d fenêtre(s) 1h mise(s) à jour dans %s.",
            batch_id,
            nb_propres,
            nb_fenetres,
            TABLE_METEO_TEMPS_REEL,
        )
    finally:
        for vue in (vue_mesures, vue_fenetres, vue_agg):
            spark.catalog.dropTempView(vue)
        df_propre.unpersist()


def lancer_streaming(
    spark: SparkSession,
    dir_entree: Path = DIR_FLUX_ENTREE,
    dir_checkpoint: Path = DIR_FLUX_CHECKPOINT,
    trigger_seconds: int = 30,
    available_now: bool = False,
) -> None:
    """Démarre la requête Structured Streaming vers `local.meteo.meteo_temps_reel`."""
    dir_entree.mkdir(parents=True, exist_ok=True)
    dir_checkpoint.mkdir(parents=True, exist_ok=True)

    initialiser_tables_streaming(spark)

    df_flux = (
        spark.readStream.schema(SCHEMA_OPENWEATHERMAP)
        .option("pathGlobFilter", "*.json")
        .option("maxFilesPerTrigger", 200)
        .json(str(dir_entree))
    )

    writer = (
        df_flux.writeStream.outputMode("append")
        .option("checkpointLocation", str(dir_checkpoint))
        .foreachBatch(traiter_micro_lot)
    )

    if available_now:
        logger.info(
            "Démarrage Structured Streaming en mode `availableNow` (rattrapage puis arrêt propre)..."
        )
        query = writer.trigger(availableNow=True).start()
    else:
        logger.info(
            "Démarrage Structured Streaming en mode continu (micro-lot toutes les %d s) | "
            "entrée=%s | checkpoint=%s",
            trigger_seconds,
            dir_entree,
            dir_checkpoint,
        )
        query = writer.trigger(processingTime=f"{trigger_seconds} seconds").start()

    query.awaitTermination()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Étape E : Traitement par micro-lots Structured Streaming -> meteo_temps_reel."
    )
    parser.add_argument(
        "--trigger-seconds",
        type=int,
        default=30,
        help="Intervalle de micro-lot en secondes (mode continu, défaut : 30)",
    )
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Traiter tous les nouveaux fichiers présents puis s'arrêter (utile pour tester la reprise)",
    )
    parser.add_argument(
        "--afficher-resultat",
        action="store_true",
        help="Afficher un aperçu de `meteo_temps_reel` après arrêt (utile avec --available-now)",
    )
    args = parser.parse_args()

    spark = creer_spark_session("INF438-EtapeE-StructuredStreaming")
    try:
        lancer_streaming(
            spark=spark,
            trigger_seconds=args.trigger_seconds,
            available_now=args.available_now,
        )
        if args.afficher_resultat:
            spark.sql(f"REFRESH TABLE {TABLE_METEO_TEMPS_REEL}")
            print("\n=== Aperçu de local.meteo.meteo_temps_reel ===")
            spark.sql(
                f"""
                SELECT ville_nom, fenetre_debut, fenetre_fin,
                       temperature_moy_c, humidite_moy_pct, vent_moy_kmh, nb_mesures
                FROM {TABLE_METEO_TEMPS_REEL}
                ORDER BY fenetre_debut DESC, ville_nom
                """
            ).show(50, truncate=False)
        return 0
    except KeyboardInterrupt:
        logger.info("Arrêt demandé par l'utilisateur (Ctrl+C). Checkpoint sauvegardé.")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
