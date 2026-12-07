"""Utilitaires standard (sans dépendance externe) pour la table des 81 villes turques."""

from __future__ import annotations

import csv
import math
from pathlib import Path
from typing import Any


def distance_haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Calcule la distance géodésique (km) entre deux points (lat, lon)."""
    rayon_terre_km = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    return 2.0 * rayon_terre_km * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))


def charger_villes(chemin_csv: Path) -> list[dict[str, Any]]:
    """Charge la table de référence des 81 chefs-lieux de provinces turques."""
    villes: list[dict[str, Any]] = []
    with chemin_csv.open("r", encoding="utf-8", newline="") as f:
        lecteur = csv.DictReader(f)
        for ligne in lecteur:
            villes.append(
                {
                    "ville_id": int(ligne["ville_id"]),
                    "nom": ligne["nom"],
                    "nom_ascii": ligne["nom_ascii"],
                    "latitude": float(ligne["latitude"]),
                    "longitude": float(ligne["longitude"]),
                    "region": ligne["region"],
                    "population": int(ligne["population"]),
                    "est_cotiere": ligne["est_cotiere"].lower() == "true",
                }
            )
    return villes
