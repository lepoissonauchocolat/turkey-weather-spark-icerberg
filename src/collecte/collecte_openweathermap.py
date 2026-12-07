"""Étape B2 — Collecte en temps quasi réel via OpenWeatherMap (/data/2.5/weather).

Interroge l'API gratuite Current Weather Data pour 12 villes turques (≥ 10 exigées)
toutes les 10 à 15 minutes pendant au moins 3 heures.
Chaque appel produit un fichier JSON écrit de manière atomique dans `flux/entree/`.

Note importante sur les unités :
- Sans paramètre `units`, OpenWeatherMap `/data/2.5/weather` renvoie par défaut
  la température en Kelvin (K) et la vitesse du vent en m/s.
- Nous conservons les unités brutes natives de l'API (en les consignant explicitement
  dans chaque JSON) afin que l'étape de nettoyage (C / E) effectue et démontre
  les conversions normalisées vers °C et km/h (1 m/s = 3,6 km/h).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv

from src.commun.config import (
    CHEMIN_VILLES_REF,
    DIR_FLUX_ENTREE,
    OWM_CURRENT_WEATHER_URL,
    VILLES_TEMPS_REEL_IDS,
)
from src.commun.villes import charger_villes

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("collecte_openweathermap")

_ARRET_DEMANDE = False


def _gerer_signal(signum: int, _frame: Any) -> None:
    global _ARRET_DEMANDE
    logger.info("Signal %d reçu : arrêt propre après le cycle courant.", signum)
    _ARRET_DEMANDE = True


def interroger_owm(
    session: requests.Session,
    api_key: str,
    ville: dict[str, Any],
    timeout: int = 30,
) -> dict[str, Any]:
    """Appelle /data/2.5/weather (unités standard natives : K et m/s, descriptions FR)."""
    params = {
        "lat": ville["latitude"],
        "lon": ville["longitude"],
        "appid": api_key,
        "lang": "fr",
    }
    reponse = session.get(OWM_CURRENT_WEATHER_URL, params=params, timeout=timeout)
    if reponse.status_code == 401:
        raise PermissionError(
            "Clé OpenWeatherMap refusée (HTTP 401). Vérifiez OPENWEATHERMAP_API_KEY dans `.env` "
            "(l'activation d'une nouvelle clé gratuite peut prendre plusieurs heures)."
        )
    reponse.raise_for_status()
    return reponse.json()


def construire_enregistrement(ville: dict[str, Any], brut: dict[str, Any]) -> dict[str, Any]:
    """Structure la réponse OpenWeatherMap avec tous les champs requis à l'étape B2."""
    main_block = brut.get("main", {})
    wind_block = brut.get("wind", {})
    weather_list = brut.get("weather") or [{}]
    weather_first = weather_list[0]
    coord = brut.get("coord", {})

    dt_epoch = brut.get("dt")
    horodatage_mesure = (
        datetime.fromtimestamp(dt_epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if dt_epoch is not None
        else None
    )
    horodatage_collecte = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    return {
        "source": "openweathermap",
        "ville_id": ville["ville_id"],
        "ville_nom": ville["nom"],
        "ville_nom_ascii": ville["nom_ascii"],
        "lat_demandee": ville["latitude"],
        "lng_demandee": ville["longitude"],
        "lat_api": coord.get("lat"),
        "lng_api": coord.get("lon"),
        "temperature": main_block.get("temp"),
        "temperature_min": main_block.get("temp_min"),
        "temperature_max": main_block.get("temp_max"),
        "humidite": main_block.get("humidity"),
        "pression": main_block.get("pressure"),
        "vent_vitesse": wind_block.get("speed"),
        "vent_direction": wind_block.get("deg"),
        "description": weather_first.get("description"),
        "condition_principale": weather_first.get("main"),
        "weather_code": weather_first.get("id"),
        "horodatage_mesure_epoch": dt_epoch,
        "horodatage_mesure": horodatage_mesure,
        "horodatage_collecte": horodatage_collecte,
        "unite_temperature": "K",
        "unite_vent": "m/s",
    }


def ecrire_json_atomique(dossier: Path, enregistrement: dict[str, Any]) -> Path:
    """Écrit un fichier JSON par appel dans `flux/entree/` de façon atomique."""
    ts_fichier = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    nom_fichier = f"owm_{enregistrement['ville_id']:02d}_{enregistrement['ville_nom_ascii']}_{ts_fichier}.json"
    chemin_final = dossier / nom_fichier
    chemin_tmp = dossier / f".{nom_fichier}.tmp"

    # Format JSON sur une seule ligne (JSON Lines compatible avec Spark readStream.json)
    contenu = json.dumps(enregistrement, ensure_ascii=False)
    chemin_tmp.write_text(contenu + "\n", encoding="utf-8")
    os.replace(chemin_tmp, chemin_final)
    return chemin_final


def executer_cycle(
    session: requests.Session,
    api_key: str,
    villes: list[dict[str, Any]],
    dossier_sortie: Path,
) -> tuple[int, int]:
    """Interroge toutes les villes ciblées pour un cycle donné."""
    succes = 0
    echecs = 0
    for ville in villes:
        if _ARRET_DEMANDE:
            break
        try:
            brut = interroger_owm(session, api_key, ville)
            enreg = construire_enregistrement(ville, brut)
            chemin = ecrire_json_atomique(dossier_sortie, enreg)
            temp_c = (
                round(enreg["temperature"] - 273.15, 1)
                if enreg["temperature"] is not None
                else None
            )
            logger.info(
                "  OK %-12s | %.1f °C (%.2f K) | hum=%s%% | vent=%s m/s | %s -> %s",
                ville["nom"],
                temp_c if temp_c is not None else float("nan"),
                enreg["temperature"] if enreg["temperature"] is not None else float("nan"),
                enreg["humidite"],
                enreg["vent_vitesse"],
                enreg["description"],
                chemin.name,
            )
            succes += 1
        except PermissionError:
            raise
        except Exception as exc:
            logger.error("  Échec pour %s : %s", ville["nom"], exc)
            echecs += 1
        # Petite pause pour rester très loin des quotas gratuits (60 req/min)
        time.sleep(0.3)
    return succes, echecs


def main() -> int:
    load_dotenv()

    parser = argparse.ArgumentParser(
        description="Étape B2 : Collecte OpenWeatherMap toutes les 10–15 min pendant ≥ 3 heures."
    )
    parser.add_argument(
        "--interval-minutes",
        type=float,
        default=float(os.getenv("OWM_INTERVAL_MINUTES", "12")),
        help="Intervalle entre deux cycles en minutes (recommandé : 10 à 15, défaut : 12)",
    )
    parser.add_argument(
        "--duration-minutes",
        type=float,
        default=float(os.getenv("OWM_DURATION_MINUTES", "180")),
        help="Durée totale de la collecte en minutes (minimum exigé : 180 min = 3 h)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Exécuter un seul cycle immédiat (utile pour vérifier la clé API et le flux)",
    )
    args = parser.parse_args()

    api_key = os.getenv("OPENWEATHERMAP_API_KEY", "").strip()
    if not api_key or api_key.startswith("remplacez_"):
        logger.error(
            "Variable OPENWEATHERMAP_API_KEY absente ou non configurée. "
            "Copiez `.env.example` vers `.env` et ajoutez votre clé API gratuite."
        )
        return 1

    signal.signal(signal.SIGINT, _gerer_signal)
    signal.signal(signal.SIGTERM, _gerer_signal)

    DIR_FLUX_ENTREE.mkdir(parents=True, exist_ok=True)
    toutes_villes = {v["ville_id"]: v for v in charger_villes(CHEMIN_VILLES_REF)}
    villes_cibles = [toutes_villes[vid] for vid in VILLES_TEMPS_REEL_IDS]

    session = requests.Session()
    session.headers.update({"User-Agent": "INF438-Projet-Meteo-Spark/1.0"})

    logger.info(
        "Collecte OpenWeatherMap (/data/2.5/weather) : %d villes (%s)",
        len(villes_cibles),
        ", ".join(v["nom"] for v in villes_cibles),
    )

    if args.once:
        succes, echecs = executer_cycle(session, api_key, villes_cibles, DIR_FLUX_ENTREE)
        logger.info("Cycle unique terminé : %d succès, %d échec(s).", succes, echecs)
        return 0 if echecs == 0 else 1

    intervalle_s = args.interval_minutes * 60.0
    duree_s = args.duration_minutes * 60.0
    debut_global = time.monotonic()
    cycle = 0
    total_succes = 0
    total_echecs = 0

    logger.info(
        "Planification : 1 cycle toutes les %.1f min pendant %.1f min (soit ~%d cycles).",
        args.interval_minutes,
        args.duration_minutes,
        int(duree_s // intervalle_s) + 1,
    )

    while not _ARRET_DEMANDE:
        cycle += 1
        debut_cycle = time.monotonic()
        ecoule_min = (debut_cycle - debut_global) / 60.0
        logger.info("=== Cycle %d (t = %.1f / %.1f min) ===", cycle, ecoule_min, args.duration_minutes)

        succes, echecs = executer_cycle(session, api_key, villes_cibles, DIR_FLUX_ENTREE)
        total_succes += succes
        total_echecs += echecs

        ecoule_apres = time.monotonic() - debut_global
        if ecoule_apres >= duree_s or _ARRET_DEMANDE:
            break

        attente = max(0.0, intervalle_s - (time.monotonic() - debut_cycle))
        # Ne pas dépasser significativement la fin si une dernière attente reste
        logger.info("Prochain cycle dans %.1f s...", attente)
        fin_attente = time.monotonic() + attente
        while time.monotonic() < fin_attente and not _ARRET_DEMANDE:
            time.sleep(min(1.0, fin_attente - time.monotonic()))

    logger.info(
        "Collecte OpenWeatherMap (B2) terminée : %d cycles, %d fichiers créés, %d échec(s).",
        cycle,
        total_succes,
        total_echecs,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
