"""Étape B1 — Collecte des données historiques horaires via Open-Meteo.

Récupère les données horaires de 2020 à 2024 pour les chefs-lieux des 81 provinces
turques (température, humidité, pression, vitesse et direction du vent, code météo)
et les enregistre en CSV dans `donnees/brut/open_meteo/`.

Fonctionnalités clés :
- Reprise automatique (ignore les villes déjà téléchargées sauf si `--force`)
- Écriture atomique (`.tmp` puis renommage) pour éviter tout fichier corrompu
- Gestion du rate-limiting (HTTP 429) avec backoff exponentiel
- Conservation de `ville_id`, des coordonnées demandées ET des coordonnées renvoyées
  par l'API pour documenter le décalage de grille ERA5 (étape B Q3 et étape C).
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

from src.commun.config import (
    CHEMIN_VILLES_REF,
    DIR_OPEN_METEO,
    OPEN_METEO_ARCHIVE_URL,
    OPEN_METEO_DATE_DEBUT,
    OPEN_METEO_DATE_FIN,
    OPEN_METEO_VARIABLES_HORAIRES,
)
from src.commun.villes import charger_villes, distance_haversine_km

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("collecte_open_meteo")

COLONNES_CSV = [
    "ville_id",
    "ville_nom",
    "lat_demandee",
    "lng_demandee",
    "lat_api",
    "lng_api",
    "horodatage",
    "temperature_2m",
    "relative_humidity_2m",
    "surface_pressure",
    "wind_speed_10m",
    "wind_direction_10m",
    "weather_code",
    "unite_temperature",
    "unite_vent",
]


def interroger_open_meteo(
    session: requests.Session,
    latitude: float,
    longitude: float,
    date_debut: str,
    date_fin: str,
    max_tentatives: int = 6,
) -> dict[str, Any]:
    """Appelle l'API Open-Meteo Historical Weather avec backoff sur erreurs/429."""
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": date_debut,
        "end_date": date_fin,
        "hourly": ",".join(OPEN_METEO_VARIABLES_HORAIRES),
        "timezone": "UTC",
    }

    delai_backoff = 5.0
    for tentative in range(1, max_tentatives + 1):
        try:
            reponse = session.get(OPEN_METEO_ARCHIVE_URL, params=params, timeout=90)
            if reponse.status_code == 200:
                payload = reponse.json()
                if "hourly" not in payload or "time" not in payload["hourly"]:
                    raise ValueError(f"Réponse Open-Meteo incomplète : clés={list(payload.keys())}")
                return payload

            if reponse.status_code == 429:
                retry_after = reponse.headers.get("Retry-After")
                attente = float(retry_after) if retry_after and retry_after.isdigit() else delai_backoff
                logger.warning(
                    "HTTP 429 (limite de débit Open-Meteo), tentative %d/%d — pause de %.1f s...",
                    tentative,
                    max_tentatives,
                    attente,
                )
                time.sleep(attente)
                delai_backoff = min(delai_backoff * 2.0, 120.0)
                continue

            if reponse.status_code >= 500:
                logger.warning(
                    "Erreur serveur HTTP %d, tentative %d/%d — pause de %.1f s...",
                    reponse.status_code,
                    tentative,
                    max_tentatives,
                    delai_backoff,
                )
                time.sleep(delai_backoff)
                delai_backoff = min(delai_backoff * 2.0, 120.0)
                continue

            reponse.raise_for_status()
        except (requests.RequestException, ValueError) as exc:
            if tentative == max_tentatives:
                raise RuntimeError(
                    f"Échec définitif Open-Meteo après {max_tentatives} tentatives "
                    f"(lat={latitude}, lng={longitude}) : {exc}"
                ) from exc
            logger.warning(
                "Erreur réseau/parse (%s), tentative %d/%d — pause de %.1f s...",
                exc,
                tentative,
                max_tentatives,
                delai_backoff,
            )
            time.sleep(delai_backoff)
            delai_backoff = min(delai_backoff * 2.0, 120.0)

    raise RuntimeError("Nombre maximal de tentatives dépassé pour Open-Meteo.")


def ecrire_csv_ville(
    chemin_sortie: Path,
    ville: dict[str, Any],
    payload: dict[str, Any],
) -> dict[str, Any]:
    """Écrit le CSV d'une ville de manière atomique et retourne ses métadonnées."""
    hourly = payload["hourly"]
    unites = payload.get("hourly_units", {})
    unite_temp = unites.get("temperature_2m", "°C")
    unite_vent = unites.get("wind_speed_10m", "km/h")

    lat_api = float(payload["latitude"])
    lng_api = float(payload["longitude"])

    horodatages = hourly["time"]
    n_lignes = len(horodatages)
    temp = hourly.get("temperature_2m", [None] * n_lignes)
    hum = hourly.get("relative_humidity_2m", [None] * n_lignes)
    pres = hourly.get("surface_pressure", [None] * n_lignes)
    vent_v = hourly.get("wind_speed_10m", [None] * n_lignes)
    vent_d = hourly.get("wind_direction_10m", [None] * n_lignes)
    wcode = hourly.get("weather_code", [None] * n_lignes)

    chemin_tmp = chemin_sortie.with_suffix(".csv.tmp")
    with chemin_tmp.open("w", encoding="utf-8", newline="") as f:
        ecrivain = csv.writer(f)
        ecrivain.writerow(COLONNES_CSV)
        for i in range(n_lignes):
            ecrivain.writerow(
                [
                    ville["ville_id"],
                    ville["nom"],
                    ville["latitude"],
                    ville["longitude"],
                    lat_api,
                    lng_api,
                    horodatages[i],
                    temp[i],
                    hum[i],
                    pres[i],
                    vent_v[i],
                    vent_d[i],
                    wcode[i],
                    unite_temp,
                    unite_vent,
                ]
            )
    os.replace(chemin_tmp, chemin_sortie)

    delta_lat = round(lat_api - ville["latitude"], 6)
    delta_lng = round(lng_api - ville["longitude"], 6)
    dist_km = round(
        distance_haversine_km(ville["latitude"], ville["longitude"], lat_api, lng_api), 3
    )

    return {
        "ville_id": ville["ville_id"],
        "ville_nom": ville["nom"],
        "fichier": chemin_sortie.name,
        "nb_lignes": n_lignes,
        "taille_octets": chemin_sortie.stat().st_size,
        "lat_demandee": ville["latitude"],
        "lng_demandee": ville["longitude"],
        "lat_api": lat_api,
        "lng_api": lng_api,
        "delta_lat": delta_lat,
        "delta_lng": delta_lng,
        "distance_km": dist_km,
        "correspondance_exacte": (lat_api == ville["latitude"] and lng_api == ville["longitude"]),
        "hourly_units": unites,
        "elevation_api_m": payload.get("elevation"),
    }


def fichier_csv_valide(chemin_csv: Path, nb_min_lignes: int = 100) -> bool:
    """Vérifie qu'un CSV déjà présent est non vide et contient des données."""
    if not chemin_csv.exists() or chemin_csv.stat().st_size < 1024:
        return False
    try:
        with chemin_csv.open("r", encoding="utf-8") as f:
            for idx, _ in enumerate(f):
                if idx >= nb_min_lignes:
                    return True
    except OSError:
        return False
    return False


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Étape B1 : Collecte historique Open-Meteo (2020–2024) pour les 81 provinces turques."
    )
    parser.add_argument("--start-date", default=OPEN_METEO_DATE_DEBUT, help="Date de début (YYYY-MM-DD)")
    parser.add_argument("--end-date", default=OPEN_METEO_DATE_FIN, help="Date de fin (YYYY-MM-DD)")
    parser.add_argument(
        "--delay",
        type=float,
        default=1.5,
        help="Pause en secondes entre deux villes pour respecter les limites de débit Open-Meteo",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Limiter le nombre de villes (utile uniquement pour un test rapide)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Retélécharger même si le fichier CSV existe déjà",
    )
    args = parser.parse_args()

    DIR_OPEN_METEO.mkdir(parents=True, exist_ok=True)
    villes = charger_villes(CHEMIN_VILLES_REF)
    if args.limit is not None:
        villes = villes[: args.limit]

    chemin_meta = DIR_OPEN_METEO / "_metadonnees_b1.json"
    meta_existantes: dict[str, dict[str, Any]] = {}
    if chemin_meta.exists():
        try:
            donnees_meta = json.loads(chemin_meta.read_text(encoding="utf-8"))
            for item in donnees_meta.get("villes", []):
                meta_existantes[str(item["ville_id"])] = item
        except (OSError, json.JSONDecodeError):
            meta_existantes = {}

    session = requests.Session()
    session.headers.update({"User-Agent": "INF438-Projet-Meteo-Spark/1.0 (usage academique)"})

    logger.info(
        "Démarrage collecte Open-Meteo : %d villes, période %s -> %s",
        len(villes),
        args.start_date,
        args.end_date,
    )

    erreurs: list[str] = []
    for idx, ville in enumerate(villes, start=1):
        nom_fichier = f"{ville['ville_id']:02d}_{ville['nom_ascii']}.csv"
        chemin_csv = DIR_OPEN_METEO / nom_fichier

        if not args.force and fichier_csv_valide(chemin_csv):
            logger.info(
                "[%02d/%02d] Déjà présent (ignoré) : %s (%s)",
                idx,
                len(villes),
                ville["nom"],
                nom_fichier,
            )
            continue

        try:
            logger.info("[%02d/%02d] Téléchargement : %s...", idx, len(villes), ville["nom"])
            payload = interroger_open_meteo(
                session=session,
                latitude=ville["latitude"],
                longitude=ville["longitude"],
                date_debut=args.start_date,
                date_fin=args.end_date,
            )
            info = ecrire_csv_ville(chemin_csv, ville, payload)
            meta_existantes[str(ville["ville_id"])] = info
            logger.info(
                "[%02d/%02d] OK %s : %d lignes | %.2f Mo | écart coord = %.2f km (API: %.4f, %.4f)",
                idx,
                len(villes),
                ville["nom"],
                info["nb_lignes"],
                info["taille_octets"] / (1024 * 1024),
                info["distance_km"],
                info["lat_api"],
                info["lng_api"],
            )
        except Exception as exc:
            msg = f"{ville['nom']} (id={ville['ville_id']}): {exc}"
            logger.error("Échec pour %s", msg)
            erreurs.append(msg)

        # Sauvegarde incrémentale des métadonnées après chaque ville
        synthese = {
            "date_collecte_utc": datetime.now(timezone.utc).isoformat(),
            "periode": {"debut": args.start_date, "fin": args.end_date},
            "nb_villes_collectees": len(meta_existantes),
            "villes": sorted(meta_existantes.values(), key=lambda x: x["ville_id"]),
        }
        chemin_meta.write_text(json.dumps(synthese, ensure_ascii=False, indent=2), encoding="utf-8")

        if idx < len(villes):
            time.sleep(args.delay)

    if erreurs:
        logger.error("Collecte terminée avec %d erreur(s) : %s", len(erreurs), erreurs)
        return 1

    logger.info("Collecte Open-Meteo (B1) terminée avec succès (%d villes).", len(villes))
    return 0


if __name__ == "__main__":
    sys.exit(main())
