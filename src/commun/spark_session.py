"""Création et configuration centralisée de la SparkSession avec Apache Iceberg 1.7.1.

Utilisable de manière identique par les étapes C, D, E (et par les benchmarks
de l'étape F et vérifications de l'étape G).
"""

from __future__ import annotations

import os
from typing import Any

from pyspark.sql import SparkSession

from src.commun.config import DIR_WAREHOUSE, ICEBERG_CATALOG, ICEBERG_NAMESPACE, RACINE_PROJET


def creer_spark_session(
    app_name: str,
    master: str | None = None,
    driver_memory: str | None = None,
    extra_configs: dict[str, Any] | None = None,
) -> SparkSession:
    """Initialise une SparkSession configurée avec le catalogue Apache Iceberg `local`."""
    DIR_WAREHOUSE.mkdir(parents=True, exist_ok=True)
    dir_spark_events = RACINE_PROJET / "resultats" / "spark-events"
    dir_spark_events.mkdir(parents=True, exist_ok=True)

    master_eff = master or os.getenv("SPARK_MASTER", "local[4]")
    mem_eff = driver_memory or os.getenv("SPARK_DRIVER_MEMORY", "2g")
    eventlog_dir = os.getenv("SPARK_EVENTLOG_DIR", f"file://{dir_spark_events}")

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master_eff)
        # Configuration Apache Iceberg (catalogue Hadoop sur système de fichiers local)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.warehouse", str(DIR_WAREHOUSE))
        .config("spark.sql.defaultCatalog", ICEBERG_CATALOG)
        # Fuseau horaire UTC fixe pour éviter tout décalage lors du partitionnement par date
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.iceberg.handle-timestamp-without-timezone", "true")
        # Optimisations Spark SQL (alignées sur le Tableau 6 de l'article + dimensionnées pour le mode local)
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "16"))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")
        # Ressources locales, Spark UI et journalisation History Server
        .config("spark.driver.memory", mem_eff)
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.ui.port", os.getenv("SPARK_UI_PORT", "4040"))
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", eventlog_dir)
    )

    if extra_configs:
        for cle, valeur in extra_configs.items():
            builder = builder.config(cle, str(valeur))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))

    # Garantit l'existence du namespace `local.meteo`
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}")
    return spark
