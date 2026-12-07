# Image officielle Apache Spark 3.5.1 (Scala 2.12, Java 11, Python 3)
# Correspond à la pile logicielle exacte de l'article de référence (Borodii et al., 2025)
FROM apache/spark:3.5.1-scala2.12-java11-python3-ubuntu

USER root

ENV DEBIAN_FRONTEND=noninteractive \
    SPARK_HOME=/opt/spark \
    PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONUNBUFFERED=1

# Outils système nécessaires (curl pour récupérer le JAR Iceberg, polices pour Matplotlib)
RUN apt-get update && apt-get install -y --no-install-recommends \
        curl \
        ca-certificates \
        python3-pip \
        fonts-dejavu-core \
    && rm -rf /var/lib/apt/lists/*

# Pré-installation d'Apache Iceberg 1.7.1 pour Spark 3.5 (Scala 2.12)
# Évite tout téléchargement Maven au lancement (reproductibilité garantie)
ARG ICEBERG_VERSION=1.7.1
RUN curl -fsSL \
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
    -o "${SPARK_HOME}/jars/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar"

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip3 install --no-cache-dir --upgrade pip \
    && pip3 install --no-cache-dir -r /app/requirements.txt

# Création des répertoires de travail imposés par l'énoncé
RUN mkdir -p \
    /app/donnees/reference \
    /app/donnees/brut/open_meteo \
    /app/flux/entree \
    /app/flux/checkpoint \
    /app/warehouse \
    /app/resultats/analyses \
    /app/resultats/visualisations \
    /app/resultats/mesures \
    /app/echantillons

# Exposition de l'interface web Spark UI (suivi des jobs et du GC Time à l'étape F)
EXPOSE 4040

CMD ["sleep", "infinity"]
