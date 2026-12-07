"""Rapport automatique de l'étape B et génération des échantillons (Livrable 3).

Répond de façon chiffrée aux trois questions du rapport pour l'étape B :
1. Nombre de lignes et volume disque de chaque source (Open-Meteo, OpenWeatherMap, villes).
2. Unités brutes renvoyées par chaque API (température et vitesse du vent).
3. Écarts entre coordonnées demandées et coordonnées renvoyées par Open-Meteo.

Exporte également un échantillon léger dans `echantillons/` (versionnable sur GitHub).
"""

from __future__ import annotations

import csv
import json
import statistics
import sys
from pathlib import Path
from typing import Any

from src.commun.config import (
    CHEMIN_VILLES_REF,
    DIR_ANALYSES,
    DIR_ECHANTILLONS,
    DIR_FLUX_ENTREE,
    DIR_OPEN_METEO,
)
from src.commun.villes import distance_haversine_km


def analyser_open_meteo() -> dict[str, Any]:
    fichiers = sorted(p for p in DIR_OPEN_METEO.glob("*.csv") if not p.name.startswith("_"))
    total_lignes = 0
    total_octets = 0
    unites_temp: set[str] = set()
    unites_vent: set[str] = set()
    ecarts_villes: list[dict[str, Any]] = []

    for f in fichiers:
        total_octets += f.stat().st_size
        with f.open("r", encoding="utf-8", newline="") as fh:
            lecteur = csv.DictReader(fh)
            premiere = None
            n_f = 0
            for ligne in lecteur:
                if premiere is None:
                    premiere = ligne
                n_f += 1
            total_lignes += n_f
            if premiere:
                unites_temp.add(premiere.get("unite_temperature", ""))
                unites_vent.add(premiere.get("unite_vent", ""))
                lat_d = float(premiere["lat_demandee"])
                lng_d = float(premiere["lng_demandee"])
                lat_a = float(premiere["lat_api"])
                lng_a = float(premiere["lng_api"])
                dist = distance_haversine_km(lat_d, lng_d, lat_a, lng_a)
                ecarts_villes.append(
                    {
                        "ville_id": int(premiere["ville_id"]),
                        "ville_nom": premiere["ville_nom"],
                        "lat_demandee": lat_d,
                        "lng_demandee": lng_d,
                        "lat_api": lat_a,
                        "lng_api": lng_a,
                        "delta_lat": round(abs(lat_a - lat_d), 6),
                        "delta_lng": round(abs(lng_a - lng_d), 6),
                        "distance_km": round(dist, 3),
                        "exact": (lat_a == lat_d and lng_a == lng_d),
                    }
                )

    distances = [e["distance_km"] for e in ecarts_villes]
    nb_exactes = sum(1 for e in ecarts_villes if e["exact"])
    return {
        "nb_fichiers_csv": len(fichiers),
        "nb_lignes_donnees": total_lignes,
        "volume_octets": total_octets,
        "volume_mo": round(total_octets / (1024 * 1024), 2),
        "unites_temperature": sorted(u for u in unites_temp if u),
        "unites_vent": sorted(u for u in unites_vent if u),
        "coordonnees": {
            "nb_villes_analysees": len(ecarts_villes),
            "nb_correspondances_exactes": nb_exactes,
            "nb_villes_decalees": len(ecarts_villes) - nb_exactes,
            "distance_min_km": min(distances) if distances else None,
            "distance_mediane_km": round(statistics.median(distances), 3) if distances else None,
            "distance_moyenne_km": round(statistics.mean(distances), 3) if distances else None,
            "distance_max_km": max(distances) if distances else None,
            "exemples_plus_grands_ecarts": sorted(
                ecarts_villes, key=lambda x: x["distance_km"], reverse=True
            )[:10],
        },
    }


def analyser_openweathermap() -> dict[str, Any]:
    fichiers = sorted(p for p in DIR_FLUX_ENTREE.glob("*.json") if not p.name.startswith("."))
    total_octets = 0
    total_lignes = 0
    unites_temp: set[str] = set()
    unites_vent: set[str] = set()
    villes_vues: set[str] = set()
    horodatages: list[str] = []

    for f in fichiers:
        total_octets += f.stat().st_size
        for ligne in f.read_text(encoding="utf-8").splitlines():
            if not ligne.strip():
                continue
            obj = json.loads(ligne)
            total_lignes += 1
            if obj.get("unite_temperature"):
                unites_temp.add(obj["unite_temperature"])
            if obj.get("unite_vent"):
                unites_vent.add(obj["unite_vent"])
            if obj.get("ville_nom"):
                villes_vues.add(obj["ville_nom"])
            if obj.get("horodatage_collecte"):
                horodatages.append(obj["horodatage_collecte"])

    return {
        "nb_fichiers_json": len(fichiers),
        "nb_lignes_mesures": total_lignes,
        "nb_villes_distinctes": len(villes_vues),
        "villes": sorted(villes_vues),
        "volume_octets": total_octets,
        "volume_ko": round(total_octets / 1024, 2),
        "unites_temperature": sorted(unites_temp),
        "unites_vent": sorted(unites_vent),
        "premiere_collecte_utc": min(horodatages) if horodatages else None,
        "derniere_collecte_utc": max(horodatages) if horodatages else None,
    }


def exporter_echantillons() -> None:
    """Crée des échantillons légers dans `echantillons/` pour le dépôt GitHub."""
    DIR_ECHANTILLONS.mkdir(parents=True, exist_ok=True)

    # Échantillon Open-Meteo : 24 premières heures de 3 villes (72 lignes)
    fichiers_om = sorted(p for p in DIR_OPEN_METEO.glob("*.csv") if not p.name.startswith("_"))
    if fichiers_om:
        cibles = [p for p in fichiers_om if p.name.startswith(("06_", "34_", "07_"))] or fichiers_om[:3]
        dest_om = DIR_ECHANTILLONS / "open_meteo_echantillon.csv"
        entete_ecrite = False
        with dest_om.open("w", encoding="utf-8", newline="") as out:
            ecrivain = None
            for f in cibles:
                with f.open("r", encoding="utf-8", newline="") as inp:
                    lecteur = csv.reader(inp)
                    entete = next(lecteur, None)
                    if entete and not entete_ecrite:
                        ecrivain = csv.writer(out)
                        ecrivain.writerow(entete)
                        entete_ecrite = True
                    for i, row in enumerate(lecteur):
                        if i >= 24:
                            break
                        if ecrivain:
                            ecrivain.writerow(row)

    # Échantillon OpenWeatherMap : jusqu'à 12 fichiers JSON regroupés en JSONL
    fichiers_owm = sorted(p for p in DIR_FLUX_ENTREE.glob("*.json") if not p.name.startswith("."))
    if fichiers_owm:
        dest_owm = DIR_ECHANTILLONS / "openweathermap_echantillon.jsonl"
        lignes = [f.read_text(encoding="utf-8").strip() for f in fichiers_owm[:12]]
        dest_owm.write_text("\n".join(lignes) + "\n", encoding="utf-8")


def main() -> int:
    DIR_ANALYSES.mkdir(parents=True, exist_ok=True)
    with CHEMIN_VILLES_REF.open("r", encoding="utf-8") as f:
        nb_villes_ref = sum(1 for _ in f) - 1

    rapport = {
        "villes_reference": {
            "fichier": str(CHEMIN_VILLES_REF.name),
            "nb_lignes": nb_villes_ref,
            "volume_ko": round(CHEMIN_VILLES_REF.stat().st_size / 1024, 2),
        },
        "open_meteo_b1": analyser_open_meteo(),
        "openweathermap_b2": analyser_openweathermap(),
    }

    exporter_echantillons()

    chemin_out = DIR_ANALYSES / "rapport_etape_b.json"
    chemin_out.write_text(json.dumps(rapport, ensure_ascii=False, indent=2), encoding="utf-8")

    print("=" * 72)
    print("SYNTHÈSE DE LA COLLECTE — ÉTAPE B")
    print("=" * 72)
    print(f"Table de référence villes : {nb_villes_ref} lignes ({rapport['villes_reference']['volume_ko']} Ko)")
    om = rapport["open_meteo_b1"]
    print(
        f"Open-Meteo (B1)           : {om['nb_fichiers_csv']} fichiers CSV | "
        f"{om['nb_lignes_donnees']:,} lignes | {om['volume_mo']} Mo"
    )
    print(
        f"  Unités Open-Meteo       : temp={om['unites_temperature']} | vent={om['unites_vent']}"
    )
    c = om["coordonnees"]
    print(
        f"  Coordonnées Open-Meteo  : {c['nb_correspondances_exactes']}/{c['nb_villes_analysees']} exactes, "
        f"{c['nb_villes_decalees']} décalées | "
        f"écart médian={c['distance_mediane_km']} km, max={c['distance_max_km']} km"
    )
    owm = rapport["openweathermap_b2"]
    print(
        f"OpenWeatherMap (B2)       : {owm['nb_fichiers_json']} fichiers JSON | "
        f"{owm['nb_lignes_mesures']:,} mesures ({owm['nb_villes_distinctes']} villes) | {owm['volume_ko']} Ko"
    )
    print(
        f"  Unités OpenWeatherMap   : temp={owm['unites_temperature']} | vent={owm['unites_vent']}"
    )
    print(f"Rapport complet sauvegardé dans : {chemin_out}")
    print("=" * 72)
    return 0


if __name__ == "__main__":
    sys.exit(main())
