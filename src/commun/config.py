"""Configuration centralisée du pipeline météo (INF 438).

Regroupe les chemins imposés, les noms de tables Apache Iceberg, les seuils
métier de nettoyage/enrichissement et les paramètres des APIs.
"""

from __future__ import annotations

import os
from pathlib import Path

# Racine du projet (résolue automatiquement par rapport à ce fichier)
RACINE_PROJET = Path(__file__).resolve().parents[2]

# Chemins imposés par l'énoncé
CHEMIN_VILLES_REF = RACINE_PROJET / "donnees" / "reference" / "villes_turquie.csv"
DIR_OPEN_METEO = RACINE_PROJET / "donnees" / "brut" / "open_meteo"
DIR_FLUX_ENTREE = RACINE_PROJET / "flux" / "entree"
DIR_FLUX_CHECKPOINT = RACINE_PROJET / "flux" / "checkpoint"
DIR_WAREHOUSE = Path(os.getenv("ICEBERG_WAREHOUSE", str(RACINE_PROJET / "warehouse")))
DIR_ANALYSES = RACINE_PROJET / "resultats" / "analyses"
DIR_VISUALISATIONS = RACINE_PROJET / "resultats" / "visualisations"
DIR_MESURES = RACINE_PROJET / "resultats" / "mesures"
DIR_ECHANTILLONS = RACINE_PROJET / "echantillons"

# Catalogue et noms de tables Apache Iceberg imposés par le cahier des charges
ICEBERG_CATALOG = "local"
ICEBERG_NAMESPACE = "meteo"
TABLE_VILLES = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.villes"
TABLE_METEO_HORAIRE = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.meteo_horaire"
TABLE_METEO_HORAIRE_VILLES = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.meteo_horaire_villes"
TABLE_METEO_TEMPS_REEL = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.meteo_temps_reel"

# Bornes de validation de cohérence météorologique (Turquie)
# Justifications :
# - Température : records officiels MGM en Turquie : -46,4 °C (Çaldıran, 1990) et +49,5 °C (Sarıcakaya, 2023).
# - Humidité relative : bornes physiques [0 %, 100 %].
# - Pression de surface : les chefs-lieux d'Anatolie orientale (Erzurum ~1890 m, Kars ~1768 m, Van ~1725 m)
#   présentent une pression de surface normale autour de 800–830 hPa ; borne basse fixée à 750 hPa.
# - Vitesse du vent : [0, 250] km/h (exclut valeurs négatives ou pics capteurs impossibles).
# - Direction du vent : angle météorologique [0°, 360°].
SEUILS_COHERENCE = {
    "temp_min_c": -50.0,
    "temp_max_c": 55.0,
    "humidite_min_pct": 0.0,
    "humidite_max_pct": 100.0,
    "pression_min_hpa": 750.0,
    "pression_max_hpa": 1060.0,
    "vent_min_kmh": 0.0,
    "vent_max_kmh": 250.0,
    "vent_dir_min_deg": 0.0,
    "vent_dir_max_deg": 360.0,
}

# Seuils de catégorisation thermique (en °C)
# Justifications :
# - Froid (< 10 °C) : conditions hivernales / besoin de chauffage.
# - Tempéré ([10 °C, 25 °C[) : plage de confort thermique modéré.
# - Chaud (>= 25 °C) : définition météorologique OMM/MGM d'un « jour d'été » (yaz günü).
SEUIL_FROID_MAX_C = 10.0
SEUIL_CHAUD_MIN_C = 25.0

# Facteur de conversion vitesse du vent : 1 m/s = 3,6 km/h
FACTEUR_MS_VERS_KMH = 3.6
OFFSET_KELVIN_CELSIUS = 273.15

# Paramètres Open-Meteo (étape B1)
OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
OPEN_METEO_DATE_DEBUT = "2020-01-01"
OPEN_METEO_DATE_FIN = "2024-12-31"
OPEN_METEO_VARIABLES_HORAIRES = [
    "temperature_2m",
    "relative_humidity_2m",
    "surface_pressure",
    "wind_speed_10m",
    "wind_direction_10m",
    "weather_code",
]

# Paramètres OpenWeatherMap (étape B2 — Current Weather Data /data/2.5/weather uniquement)
OWM_CURRENT_WEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"
# 12 villes couvrant les 7 régions de Turquie (côtières et intérieures), >= 10 exigées
VILLES_TEMPS_REEL_IDS = [
    34,  # İstanbul (Marmara, côtière)
    6,   # Ankara (Anatolie centrale, intérieure)
    35,  # İzmir (Égée, côtière)
    7,   # Antalya (Méditerranée, côtière)
    16,  # Bursa (Marmara, intérieure)
    1,   # Adana (Méditerranée, intérieure)
    27,  # Gaziantep (Anatolie du Sud-Est, intérieure)
    42,  # Konya (Anatolie centrale, intérieure)
    61,  # Trabzon (Mer Noire, côtière)
    21,  # Diyarbakır (Anatolie du Sud-Est, intérieure)
    25,  # Erzurum (Anatolie orientale, intérieure / haute altitude)
    55,  # Samsun (Mer Noire, côtière)
]

# Mapping des codes WMO (Open-Meteo) vers catégories françaises lisibles
WMO_CATEGORIES_FR = {
    0: "Ciel dégagé",
    1: "Principalement dégagé",
    2: "Partiellement nuageux",
    3: "Couvert",
    45: "Brouillard",
    48: "Brouillard givrant",
    51: "Bruine",
    53: "Bruine",
    55: "Bruine",
    56: "Bruine verglaçante",
    57: "Bruine verglaçante",
    61: "Pluie",
    63: "Pluie",
    65: "Pluie",
    66: "Pluie verglaçante",
    67: "Pluie verglaçante",
    71: "Neige",
    73: "Neige",
    75: "Neige",
    77: "Neige",
    80: "Averses de pluie",
    81: "Averses de pluie",
    82: "Averses de pluie",
    85: "Averses de neige",
    86: "Averses de neige",
    95: "Orage",
    96: "Orage",
    99: "Orage",
}
