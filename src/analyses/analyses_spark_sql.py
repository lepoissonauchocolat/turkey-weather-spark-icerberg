"""Étape D (partie 1) — Analyses météorologiques avec Spark SQL.

Interroge la table Apache Iceberg `local.meteo.meteo_horaire_villes` en Spark SQL
et exporte tous les tableaux de résultats dans `resultats/analyses/` :
1. Statistiques descriptives par ville (moyenne, min, max, écart-type)
2. Analyses comparatives : villes côtières vs villes de l'intérieur ; régions entre elles
3. Analyses temporelles : évolution journalière (0h–23h), saisonnière et mensuelle (2020–2024)
4. Matrice de corrélation entre température, humidité, pression et vitesse du vent
5. Données agrégées dédiées aux 5 visualisations de `visualisations.py`
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession

from src.commun.config import DIR_ANALYSES, TABLE_METEO_HORAIRE_VILLES
from src.commun.spark_session import creer_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("analyses_spark_sql")


def sauvegarder_csv(df: DataFrame, nom_fichier: str) -> Path:
    """Convertit un petit DataFrame agrégé en CSV propre (encodage UTF-8)."""
    DIR_ANALYSES.mkdir(parents=True, exist_ok=True)
    chemin = DIR_ANALYSES / nom_fichier
    df.toPandas().to_csv(chemin, index=False, encoding="utf-8")
    logger.info("Exporté : %s", chemin)
    return chemin


def executer_analyses(spark: SparkSession) -> None:
    """Exécute toutes les requêtes Spark SQL de l'étape D."""
    t = TABLE_METEO_HORAIRE_VILLES
    logger.info("Lancement des analyses Spark SQL sur %s...", t)

    # -------------------------------------------------------------------------
    # 1. Statistiques descriptives par ville (81 villes)
    # -------------------------------------------------------------------------
    df_stats_ville = spark.sql(
        f"""
        SELECT
            ville_id,
            ville_libelle AS ville,
            ville AS ville_ascii,
            region,
            est_cotiere,
            MAX(population) AS population,
            COUNT(*) AS nb_mesures,
            ROUND(AVG(temperature_c), 2) AS temp_moy_c,
            ROUND(MIN(temperature_c), 2) AS temp_min_c,
            ROUND(MAX(temperature_c), 2) AS temp_max_c,
            ROUND(STDDEV(temperature_c), 2) AS temp_ecart_type_c,
            ROUND(AVG(humidite_pct), 2) AS hum_moy_pct,
            ROUND(MIN(humidite_pct), 2) AS hum_min_pct,
            ROUND(MAX(humidite_pct), 2) AS hum_max_pct,
            ROUND(STDDEV(humidite_pct), 2) AS hum_ecart_type_pct,
            ROUND(AVG(pression_hpa), 2) AS pres_moy_hpa,
            ROUND(MIN(pression_hpa), 2) AS pres_min_hpa,
            ROUND(MAX(pression_hpa), 2) AS pres_max_hpa,
            ROUND(STDDEV(pression_hpa), 2) AS pres_ecart_type_hpa,
            ROUND(AVG(vent_vitesse_kmh), 2) AS vent_moy_kmh,
            ROUND(MIN(vent_vitesse_kmh), 2) AS vent_min_kmh,
            ROUND(MAX(vent_vitesse_kmh), 2) AS vent_max_kmh,
            ROUND(STDDEV(vent_vitesse_kmh), 2) AS vent_ecart_type_kmh
        FROM {t}
        GROUP BY ville_id, ville_libelle, ville, region, est_cotiere
        ORDER BY temp_moy_c DESC
        """
    )
    sauvegarder_csv(df_stats_ville, "stats_descriptives_par_ville.csv")

    # -------------------------------------------------------------------------
    # 2a. Analyse comparative : villes côtières vs villes de l'intérieur
    # -------------------------------------------------------------------------
    df_cotiere = spark.sql(
        f"""
        WITH amplitude_jour AS (
            SELECT
                ville_id,
                est_cotiere,
                date_mesure,
                MAX(temperature_c) - MIN(temperature_c) AS amplitude_journaliere_c
            FROM {t}
            GROUP BY ville_id, est_cotiere, date_mesure
        ),
        amp_agg AS (
            SELECT
                est_cotiere,
                ROUND(AVG(amplitude_journaliere_c), 2) AS amplitude_journaliere_moy_c
            FROM amplitude_jour
            GROUP BY est_cotiere
        )
        SELECT
            CASE WHEN m.est_cotiere THEN 'Côtière' ELSE 'Intérieure' END AS type_ville,
            COUNT(DISTINCT m.ville_id) AS nb_villes,
            COUNT(*) AS nb_mesures,
            ROUND(AVG(m.temperature_c), 2) AS temp_moy_c,
            ROUND(STDDEV(m.temperature_c), 2) AS temp_ecart_type_c,
            ROUND(MIN(m.temperature_c), 2) AS temp_min_c,
            ROUND(MAX(m.temperature_c), 2) AS temp_max_c,
            a.amplitude_journaliere_moy_c,
            ROUND(AVG(m.humidite_pct), 2) AS hum_moy_pct,
            ROUND(AVG(m.pression_hpa), 2) AS pres_moy_hpa,
            ROUND(AVG(m.vent_vitesse_kmh), 2) AS vent_moy_kmh
        FROM {t} m
        JOIN amp_agg a ON m.est_cotiere = a.est_cotiere
        GROUP BY m.est_cotiere, a.amplitude_journaliere_moy_c
        ORDER BY type_ville
        """
    )
    sauvegarder_csv(df_cotiere, "comparaison_cotiere_interieure.csv")

    # -------------------------------------------------------------------------
    # 2b. Analyse comparative : les 7 régions de Turquie entre elles
    # -------------------------------------------------------------------------
    df_regions = spark.sql(
        f"""
        SELECT
            region,
            COUNT(DISTINCT ville_id) AS nb_villes,
            COUNT(*) AS nb_mesures,
            ROUND(AVG(temperature_c), 2) AS temp_moy_c,
            ROUND(STDDEV(temperature_c), 2) AS temp_ecart_type_c,
            ROUND(MIN(temperature_c), 2) AS temp_min_c,
            ROUND(MAX(temperature_c), 2) AS temp_max_c,
            ROUND(AVG(humidite_pct), 2) AS hum_moy_pct,
            ROUND(AVG(pression_hpa), 2) AS pres_moy_hpa,
            ROUND(AVG(vent_vitesse_kmh), 2) AS vent_moy_kmh,
            ROUND(100.0 * SUM(CASE WHEN categorie_temperature = 'Froid' THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_froid,
            ROUND(100.0 * SUM(CASE WHEN categorie_temperature = 'Tempéré' THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_tempere,
            ROUND(100.0 * SUM(CASE WHEN categorie_temperature = 'Chaud' THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_chaud
        FROM {t}
        GROUP BY region
        ORDER BY temp_moy_c DESC
        """
    )
    sauvegarder_csv(df_regions, "comparaison_regions.csv")

    # -------------------------------------------------------------------------
    # 3a. Analyse temporelle : profil journalier (0h–23h UTC), Côtière vs Intérieure
    # -------------------------------------------------------------------------
    df_horaire_profil = spark.sql(
        f"""
        SELECT
            HOUR(horodatage) AS heure_utc,
            CASE WHEN est_cotiere THEN 'Côtière' ELSE 'Intérieure' END AS type_ville,
            ROUND(AVG(temperature_c), 2) AS temp_moy_c,
            ROUND(AVG(humidite_pct), 2) AS hum_moy_pct,
            ROUND(AVG(vent_vitesse_kmh), 2) AS vent_moy_kmh
        FROM {t}
        GROUP BY HOUR(horodatage), est_cotiere
        ORDER BY type_ville, heure_utc
        """
    )
    sauvegarder_csv(df_horaire_profil, "evolution_journaliere_horaire.csv")

    # -------------------------------------------------------------------------
    # 3b. Analyse temporelle : évolution saisonnière (par région et globale)
    # -------------------------------------------------------------------------
    df_saisons = spark.sql(
        f"""
        WITH avec_saison AS (
            SELECT
                *,
                CASE
                    WHEN MONTH(date_mesure) IN (12, 1, 2) THEN 'Hiver'
                    WHEN MONTH(date_mesure) IN (3, 4, 5) THEN 'Printemps'
                    WHEN MONTH(date_mesure) IN (6, 7, 8) THEN 'Été'
                    ELSE 'Automne'
                END AS saison
            FROM {t}
        )
        SELECT
            saison,
            region,
            ROUND(AVG(temperature_c), 2) AS temp_moy_c,
            ROUND(MIN(temperature_c), 2) AS temp_min_c,
            ROUND(MAX(temperature_c), 2) AS temp_max_c,
            ROUND(AVG(humidite_pct), 2) AS hum_moy_pct,
            ROUND(AVG(vent_vitesse_kmh), 2) AS vent_moy_kmh
        FROM avec_saison
        GROUP BY saison, region
        ORDER BY
            CASE saison
                WHEN 'Hiver' THEN 1
                WHEN 'Printemps' THEN 2
                WHEN 'Été' THEN 3
                ELSE 4
            END,
            region
        """
    )
    sauvegarder_csv(df_saisons, "evolution_saisonniere.csv")

    # -------------------------------------------------------------------------
    # 3c. Série mensuelle 2020–2024 (globale + 6 villes représentatives)
    # -------------------------------------------------------------------------
    df_mensuel_global = spark.sql(
        f"""
        SELECT
            DATE_FORMAT(date_mesure, 'yyyy-MM') AS annee_mois,
            ROUND(AVG(temperature_c), 2) AS temp_moy_c,
            ROUND(MIN(temperature_c), 2) AS temp_min_c,
            ROUND(MAX(temperature_c), 2) AS temp_max_c,
            ROUND(AVG(humidite_pct), 2) AS hum_moy_pct
        FROM {t}
        GROUP BY DATE_FORMAT(date_mesure, 'yyyy-MM')
        ORDER BY annee_mois
        """
    )
    sauvegarder_csv(df_mensuel_global, "evolution_mensuelle_globale.csv")

    df_mensuel_villes = spark.sql(
        f"""
        SELECT
            DATE_FORMAT(date_mesure, 'yyyy-MM') AS annee_mois,
            ville_libelle AS ville,
            ville AS ville_ascii,
            ROUND(AVG(temperature_c), 2) AS temp_moy_c,
            ROUND(MIN(temperature_c), 2) AS temp_min_c,
            ROUND(MAX(temperature_c), 2) AS temp_max_c
        FROM {t}
        WHERE ville IN ('Istanbul', 'Ankara', 'Izmir', 'Antalya', 'Trabzon', 'Erzurum')
        GROUP BY DATE_FORMAT(date_mesure, 'yyyy-MM'), ville_libelle, ville
        ORDER BY ville, annee_mois
        """
    )
    sauvegarder_csv(df_mensuel_villes, "evolution_mensuelle_villes_selection.csv")

    # -------------------------------------------------------------------------
    # 3d. Températures moyennes mensuelles (1..12) par ville (pour la heatmap)
    # -------------------------------------------------------------------------
    df_heatmap = spark.sql(
        f"""
        SELECT
            ville_id,
            ville_libelle AS ville,
            region,
            MAX(population) AS population,
            MONTH(date_mesure) AS mois,
            ROUND(AVG(temperature_c), 2) AS temp_moy_c
        FROM {t}
        GROUP BY ville_id, ville_libelle, region, MONTH(date_mesure)
        ORDER BY region, ville_libelle, mois
        """
    )
    sauvegarder_csv(df_heatmap, "heatmap_mensuelle_par_ville.csv")

    # -------------------------------------------------------------------------
    # 3e. Répartition des conditions météorologiques (pour le diagramme circulaire)
    # -------------------------------------------------------------------------
    df_conditions = spark.sql(
        f"""
        SELECT
            condition_meteo,
            COUNT(*) AS nb_mesures,
            ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS part_pct
        FROM {t}
        GROUP BY condition_meteo
        ORDER BY nb_mesures DESC
        """
    )
    sauvegarder_csv(df_conditions, "repartition_conditions_meteo.csv")

    # -------------------------------------------------------------------------
    # 4. Matrice de corrélation (calculée en Spark SQL sur 100 % des mesures)
    # -------------------------------------------------------------------------
    variables = [
        ("temperature_c", "Température (°C)"),
        ("humidite_pct", "Humidité (%)"),
        ("pression_hpa", "Pression (hPa)"),
        ("vent_vitesse_kmh", "Vent (km/h)"),
    ]
    select_exprs = []
    for i, (col_a, _) in enumerate(variables):
        for j, (col_b, _) in enumerate(variables):
            if i == j:
                select_exprs.append(f"1.0 AS c_{i}_{j}")
            elif i < j:
                select_exprs.append(f"ROUND(CORR({col_a}, {col_b}), 4) AS c_{i}_{j}")

    ligne_corr = spark.sql(f"SELECT {', '.join(select_exprs)} FROM {t}").collect()[0].asDict()

    noms_lignes = [lib for _, lib in variables]
    matrice = pd.DataFrame(index=noms_lignes, columns=noms_lignes, dtype=float)
    for i, (_, lib_a) in enumerate(variables):
        for j, (_, lib_b) in enumerate(variables):
            if i == j:
                val = 1.0
            elif i < j:
                val = float(ligne_corr[f"c_{i}_{j}"])
            else:
                val = float(ligne_corr[f"c_{j}_{i}"])
            matrice.loc[lib_a, lib_b] = val

    chemin_corr = DIR_ANALYSES / "matrice_correlation.csv"
    matrice.to_csv(chemin_corr, encoding="utf-8")
    logger.info("Exporté : %s", chemin_corr)

    # Résumé console rapide
    print("=" * 72)
    print("SYNTHÈSE DES ANALYSES SPARK SQL — ÉTAPE D")
    print("=" * 72)
    print("\n--- Comparaison villes côtières vs intérieures ---")
    df_cotiere.show(truncate=False)
    print("\n--- Comparaison des 7 régions ---")
    df_regions.show(truncate=False)
    print("\n--- Matrice de corrélation (Pearson) ---")
    print(matrice.to_string())
    print("=" * 72)


def main() -> int:
    spark = creer_spark_session("INF438-EtapeD-Analyses-SparkSQL")
    try:
        executer_analyses(spark)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
