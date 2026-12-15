"""Étape C — Pipeline de nettoyage, enrichissement, jointure et écriture Apache Iceberg.

Produit les trois tables Iceberg imposées sur le modèle de l'article :
1. `local.meteo.villes`                (équivalent `world_cities`)
2. `local.meteo.meteo_horaire`         (équivalent `weather_events`, partitionnée par `date_mesure`)
3. `local.meteo.meteo_horaire_villes`  (équivalent `weather_hourly_events`, partitionnée par `date_mesure` puis `ville`)

Vérifie également l'avertissement de l'énoncé concernant la jointure exacte sur
`(latitude, longitude)` vs la jointure conservant `ville_id`, et enregistre un
rapport détaillé de qualité des données dans `resultats/analyses/rapport_etape_c.json`.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.commun.config import (
    CHEMIN_VILLES_REF,
    DIR_ANALYSES,
    DIR_OPEN_METEO,
    SEUIL_CHAUD_MIN_C,
    SEUIL_FROID_MAX_C,
    SEUILS_COHERENCE,
    TABLE_METEO_HORAIRE,
    TABLE_METEO_HORAIRE_VILLES,
    TABLE_VILLES,
)
from src.commun.nettoyage import (
    filtrer_valeurs_aberrantes,
    filtrer_valeurs_nulles,
    nettoyer_et_enrichir_meteo,
    normaliser_unites_et_categorie,
    standardiser_open_meteo,
)
from src.commun.schemas import SCHEMA_OPEN_METEO, SCHEMA_VILLES
from src.commun.spark_session import creer_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("pipeline_nettoyage")


def executer_etape_c(
    spark: SparkSession,
    chemin_villes: Path = CHEMIN_VILLES_REF,
    dir_open_meteo: Path = DIR_OPEN_METEO,
    annee_filtre: int | None = None,
    mode_ecriture: str = "replace",
) -> dict[str, Any]:
    """Exécute l'intégralité de l'étape C et retourne le bilan chiffré."""
    bilan: dict[str, Any] = {
        "seuils_coherence": SEUILS_COHERENCE,
        "seuils_categorie_c": {
            "Froid": f"< {SEUIL_FROID_MAX_C} °C",
            "Tempéré": f"[{SEUIL_FROID_MAX_C} °C, {SEUIL_CHAUD_MIN_C} °C[",
            "Chaud": f">= {SEUIL_CHAUD_MIN_C} °C",
        },
        "annee_filtre": annee_filtre,
        "mode_ecriture": mode_ecriture,
    }

    # -------------------------------------------------------------------------
    # Tâche 1 : Chargement de la table de référence `villes`
    # -------------------------------------------------------------------------
    t0 = time.perf_counter()
    logger.info("Chargement de la table de référence des villes : %s", chemin_villes)
    df_villes = (
        spark.read.option("header", True)
        .schema(SCHEMA_VILLES)
        .csv(str(chemin_villes))
        .dropDuplicates(["ville_id"])
    )
    nb_villes = df_villes.count()
    df_villes.writeTo(TABLE_VILLES).createOrReplace()
    duree_villes = round(time.perf_counter() - t0, 2)
    logger.info("Table %s écrite (%d villes) en %.2f s.", TABLE_VILLES, nb_villes, duree_villes)

    # -------------------------------------------------------------------------
    # Tâche 2 : Chargement, audit qualité, nettoyage -> `meteo_horaire`
    # -------------------------------------------------------------------------
    t1 = time.perf_counter()
    fichiers_csv = sorted(p for p in dir_open_meteo.glob("*.csv") if not p.name.startswith("_"))
    if not fichiers_csv:
        raise FileNotFoundError(
            f"Aucun fichier CSV trouvé dans {dir_open_meteo}. "
            "Exécutez d'abord l'étape B1 (`python3 -m src.collecte.collecte_open_meteo`)."
        )

    logger.info("Lecture de %d fichiers CSV Open-Meteo avec schéma explicite...", len(fichiers_csv))
    df_brut = (
        spark.read.option("header", True)
        .schema(SCHEMA_OPEN_METEO)
        .csv([str(p) for p in fichiers_csv])
    )
    df_canon = standardiser_open_meteo(df_brut)
    if annee_filtre is not None:
        df_canon = df_canon.filter(F.year("horodatage") == annee_filtre)

    # Mise en cache légère sur mémoire+disque le temps de l'audit qualité (évite de relire les CSV 4 fois)
    df_canon = df_canon.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        # Audit qualité étape par étape (pour justifier les nettoyages dans le rapport)
        nb_brut = df_canon.count()
        df_sans_nuls = filtrer_valeurs_nulles(df_canon)
        nb_sans_nuls = df_sans_nuls.count()
        df_dedup = df_sans_nuls.dropDuplicates(["ville_id", "horodatage"])
        nb_dedup = df_dedup.count()
        df_norm = normaliser_unites_et_categorie(df_dedup)
        df_valide = filtrer_valeurs_aberrantes(df_norm)
        nb_valide = df_valide.count()

        # Appel à la fonction unifiée (identique à l'étape E)
        df_meteo_horaire = nettoyer_et_enrichir_meteo(df_canon, mode_streaming=False)

        # Tri par colonne de partition + buffers Parquet dimensionnés pour petites partitions (évite OOM)
        writer_horaire = (
            df_meteo_horaire.repartition(8, "date_mesure")
            .sortWithinPartitions("date_mesure", "ville_id", "horodatage")
            .writeTo(TABLE_METEO_HORAIRE)
        )
        if mode_ecriture == "append" and spark.catalog.tableExists(TABLE_METEO_HORAIRE):
            writer_horaire.append()
        else:
            (
                writer_horaire.tableProperty("write.parquet.row-group-size-bytes", "8388608")
                .tableProperty("write.parquet.page-size-bytes", "65536")
                .tableProperty("write.distribution-mode", "none")
                .partitionedBy("date_mesure")
                .createOrReplace()
            )
    finally:
        df_canon.unpersist()
    duree_horaire = round(time.perf_counter() - t1, 2)
    logger.info(
        "Table %s écrite (%d lignes, partitionnée par date_mesure) en %.2f s.",
        TABLE_METEO_HORAIRE,
        nb_valide,
        duree_horaire,
    )

    # -------------------------------------------------------------------------
    # Vérification critique : jointure exacte sur (lat_api, lng_api) vs `ville_id`
    # -------------------------------------------------------------------------
    df_horaire_lu = spark.table(TABLE_METEO_HORAIRE).filter(
    F.year("date_mesure") == annee_filtre
) if annee_filtre is not None else spark.table(TABLE_METEO_HORAIRE)
    df_villes_lu = spark.table(TABLE_VILLES)

    nb_jointure_coord_exacte = df_horaire_lu.join(
        F.broadcast(df_villes_lu),
        (df_horaire_lu["lat_api"] == df_villes_lu["latitude"])
        & (df_horaire_lu["lng_api"] == df_villes_lu["longitude"]),
        how="inner",
    ).count()
    logger.info(
        "Diagnostic jointure exacte (lat_api, lng_api) : %d / %d lignes conservées.",
        nb_jointure_coord_exacte,
        nb_valide,
    )

    # -------------------------------------------------------------------------
    # Tâche 3 : Jointure avec `villes` (sur `ville_id`) -> `meteo_horaire_villes`
    # Partitionnée par `date_mesure` puis par `ville` (exigence de l'énoncé)
    # -------------------------------------------------------------------------
    t2 = time.perf_counter()
    df_joint = df_horaire_lu.join(
        F.broadcast(
            df_villes_lu.select(
                F.col("ville_id"),
                F.col("nom").alias("ville_libelle"),
                F.col("nom_ascii").alias("ville"),
                F.col("latitude").alias("ville_latitude"),
                F.col("longitude").alias("ville_longitude"),
                F.col("region"),
                F.col("population"),
                F.col("est_cotiere"),
            )
        ),
        on="ville_id",
        how="inner",
    )

    # Tri sur (date_mesure, ville) + buffers Parquet dimensionnés pour petites partitions
    logger.info("Écriture partitionnée de %s (date_mesure, ville)...", TABLE_METEO_HORAIRE_VILLES)
    writer_joint = (
        df_joint.repartition(16, "date_mesure")
        .sortWithinPartitions("date_mesure", "ville", "horodatage")
        .writeTo(TABLE_METEO_HORAIRE_VILLES)
    )
    if mode_ecriture == "append" and spark.catalog.tableExists(TABLE_METEO_HORAIRE_VILLES):
        writer_joint.append()
    else:
        (
            writer_joint.tableProperty("write.parquet.row-group-size-bytes", "8388608")
            .tableProperty("write.parquet.page-size-bytes", "65536")
            .tableProperty("write.distribution-mode", "none")
            .partitionedBy("date_mesure", "ville")
            .createOrReplace()
        )

    df_joint_ecrit = spark.table(TABLE_METEO_HORAIRE_VILLES)
    nb_jointure_total = df_joint_ecrit.count()
    nb_jointure_ville_id = (
        df_joint_ecrit.filter(F.year("date_mesure") == annee_filtre).count()
        if annee_filtre is not None
        else nb_jointure_total
    )
    duree_jointure = round(time.perf_counter() - t2, 2)
    logger.info(
        "Table %s écrite (%d lignes, partitionnée par date_mesure puis ville) en %.2f s.",
        TABLE_METEO_HORAIRE_VILLES,
        nb_jointure_ville_id,
        duree_jointure,
    )

    # Répartition des catégories thermiques (utile pour le rapport)
    repart_cat = {
        row["categorie_temperature"]: row["count"]
        for row in spark.table(TABLE_METEO_HORAIRE_VILLES)
        .groupBy("categorie_temperature")
        .count()
        .collect()
    }

    bilan.update(
        {
            "nb_villes": nb_villes,
            "audit_qualite": {
                "lignes_brutes": nb_brut,
                "supprimees_nulles": nb_brut - nb_sans_nuls,
                "supprimees_doublons": nb_sans_nuls - nb_dedup,
                "supprimees_aberrantes": nb_dedup - nb_valide,
                "lignes_finales_meteo_horaire": nb_valide,
                "taux_conservation_pct": round(100.0 * nb_valide / nb_brut, 4) if nb_brut else 0.0,
            },
            "comparaison_jointure": {
                "lignes_meteo_horaire": nb_valide,
                "lignes_jointure_exacte_lat_lng_api": nb_jointure_coord_exacte,
                "lignes_perdues_lat_lng_api": nb_valide - nb_jointure_coord_exacte,
                "lignes_jointure_ville_id": nb_jointure_ville_id,
                "lignes_perdues_ville_id": nb_valide - nb_jointure_ville_id,
            },
            "repartition_categories_temperature": repart_cat,
            "durees_secondes": {
                "tache_1_villes": duree_villes,
                "tache_2_meteo_horaire": duree_horaire,
                "tache_3_meteo_horaire_villes": duree_jointure,
            },
        }
    )

    DIR_ANALYSES.mkdir(parents=True, exist_ok=True)
    chemin_bilan = DIR_ANALYSES / "rapport_etape_c.json"
    chemin_bilan.write_text(json.dumps(bilan, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info("Bilan de l'étape C enregistré dans : %s", chemin_bilan)
    return bilan


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Étape C : Nettoyage Spark et création des tables Apache Iceberg."
    )
    parser.add_argument(
        "--annee",
        type=int,
        default=None,
        help="Filtrer sur une seule année (ex. 2024 pour un chargement par année ; défaut : toutes 2020–2024)",
    )
    parser.add_argument(
        "--mode",
        choices=["replace", "append"],
        default="replace",
        help="Mode d'écriture Iceberg : `replace` (défaut, crée/remplace) ou `append` (ajout incrémental par année)",
    )
    args = parser.parse_args()

    spark = creer_spark_session("INF438-EtapeC-Nettoyage-Iceberg")
    try:
        bilan = executer_etape_c(spark, annee_filtre=args.annee, mode_ecriture=args.mode)
        print("=" * 72)
        print("BILAN DE L'ÉTAPE C — NETTOYAGE ET TABLES APACHE ICEBERG")
        print("=" * 72)
        q = bilan["audit_qualite"]
        j = bilan["comparaison_jointure"]
        d = bilan["durees_secondes"]
        print(f"Villes chargées (`villes`)               : {bilan['nb_villes']}")
        print(f"Lignes brutes Open-Meteo                 : {q['lignes_brutes']:,}")
        print(f"  - Valeurs nulles écartées              : {q['supprimees_nulles']:,}")
        print(f"  - Doublons supprimés                   : {q['supprimees_doublons']:,}")
        print(f"  - Valeurs aberrantes écartées          : {q['supprimees_aberrantes']:,}")
        print(f"Lignes finales (`meteo_horaire`)         : {q['lignes_finales_meteo_horaire']:,} ({q['taux_conservation_pct']} %)")
        print(f"Test jointure exacte (lat_api, lng_api)  : {j['lignes_jointure_exacte_lat_lng_api']:,} (PERTE = {j['lignes_perdues_lat_lng_api']:,} lignes !)")
        print(f"Jointure retenue (`ville_id`)            : {j['lignes_jointure_ville_id']:,} (PERTE = {j['lignes_perdues_ville_id']:,} ligne)")
        print(f"Catégories thermiques                    : {bilan['repartition_categories_temperature']}")
        print(
            f"Durées : villes={d['tache_1_villes']}s | "
            f"meteo_horaire={d['tache_2_meteo_horaire']}s | "
            f"meteo_horaire_villes={d['tache_3_meteo_horaire_villes']}s"
        )
        print("=" * 72)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
