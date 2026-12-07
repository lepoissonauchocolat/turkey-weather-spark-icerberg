"""Tests unitaires hors-Spark (validation du référentiel, des constantes et de la collecte)."""

from __future__ import annotations

import unittest

from src.commun.config import (
    CHEMIN_VILLES_REF,
    FACTEUR_MS_VERS_KMH,
    OFFSET_KELVIN_CELSIUS,
    SEUIL_CHAUD_MIN_C,
    SEUIL_FROID_MAX_C,
    SEUILS_COHERENCE,
    VILLES_TEMPS_REEL_IDS,
    WMO_CATEGORIES_FR,
)
from src.commun.villes import charger_villes, distance_haversine_km

try:
    from src.collecte.collecte_openweathermap import construire_enregistrement
except ModuleNotFoundError:
    construire_enregistrement = None


class TestReferentielEtLogique(unittest.TestCase):
    def test_81_provinces_turques_completes(self) -> None:
        villes = charger_villes(CHEMIN_VILLES_REF)
        self.assertEqual(len(villes), 81, "La table doit contenir exactement les 81 provinces turques.")

        ids = sorted(v["ville_id"] for v in villes)
        self.assertEqual(ids, list(range(1, 82)), "Les identifiants doivent couvrir 1 à 81 sans trou.")

        noms_ascii = [v["nom_ascii"] for v in villes]
        self.assertEqual(len(set(noms_ascii)), 81, "Les noms ASCII doivent être uniques.")

        regions = {v["region"] for v in villes}
        self.assertEqual(
            regions,
            {
                "Marmara",
                "Égée",
                "Méditerranée",
                "Anatolie centrale",
                "Mer Noire",
                "Anatolie orientale",
                "Anatolie du Sud-Est",
            },
        )

        cotieres = [v for v in villes if v["est_cotiere"]]
        interieures = [v for v in villes if not v["est_cotiere"]]
        self.assertGreaterEqual(len(cotieres), 10)
        self.assertGreaterEqual(len(interieures), 50)

        for v in villes:
            self.assertTrue(35.5 <= v["latitude"] <= 42.5, f"Latitude hors Turquie pour {v['nom']}")
            self.assertTrue(25.5 <= v["longitude"] <= 45.0, f"Longitude hors Turquie pour {v['nom']}")
            self.assertGreater(v["population"], 50_000)

    def test_villes_temps_reel_au_moins_10(self) -> None:
        self.assertGreaterEqual(len(VILLES_TEMPS_REEL_IDS), 10)
        self.assertEqual(len(set(VILLES_TEMPS_REEL_IDS)), len(VILLES_TEMPS_REEL_IDS))
        villes_ids = {v["ville_id"] for v in charger_villes(CHEMIN_VILLES_REF)}
        for vid in VILLES_TEMPS_REEL_IDS:
            self.assertIn(vid, villes_ids)

    def test_haversine_distance(self) -> None:
        # Distance identique = 0 km
        self.assertAlmostEqual(distance_haversine_km(41.0082, 28.9784, 41.0082, 28.9784), 0.0, places=5)
        # Istanbul -> Ankara ≈ 350 km
        d = distance_haversine_km(41.0082, 28.9784, 39.9334, 32.8597)
        self.assertTrue(330.0 <= d <= 370.0, f"Distance inattendue Istanbul-Ankara : {d} km")

    @unittest.skipIf(construire_enregistrement is None, "Dépendances Docker (requests/dotenv) non installées sur l'hôte")
    def test_construction_enregistrement_owm(self) -> None:
        ville = {
            "ville_id": 34,
            "nom": "İstanbul",
            "nom_ascii": "Istanbul",
            "latitude": 41.0082,
            "longitude": 28.9784,
        }
        payload_brut = {
            "coord": {"lon": 28.98, "lat": 41.01},
            "weather": [{"id": 800, "main": "Clear", "description": "ciel dégagé"}],
            "main": {"temp": 293.15, "temp_min": 291.15, "temp_max": 295.15, "pressure": 1015, "humidity": 62},
            "wind": {"speed": 5.0, "deg": 180},
            "dt": 1733580000,
        }
        enreg = construire_enregistrement(ville, payload_brut)
        self.assertEqual(enreg["ville_id"], 34)
        self.assertEqual(enreg["unite_temperature"], "K")
        self.assertEqual(enreg["unite_vent"], "m/s")
        self.assertAlmostEqual(enreg["temperature"] - OFFSET_KELVIN_CELSIUS, 20.0, places=2)
        self.assertAlmostEqual(enreg["vent_vitesse"] * FACTEUR_MS_VERS_KMH, 18.0, places=2)
        self.assertEqual(enreg["description"], "ciel dégagé")
        self.assertTrue(enreg["horodatage_mesure"].endswith("Z"))

    def test_seuils_coherence_et_categories(self) -> None:
        self.assertLess(SEUILS_COHERENCE["temp_min_c"], -46.4)
        self.assertGreater(SEUILS_COHERENCE["temp_max_c"], 49.5)
        self.assertLessEqual(SEUILS_COHERENCE["pression_min_hpa"], 780.0)
        self.assertLess(SEUIL_FROID_MAX_C, SEUIL_CHAUD_MIN_C)
        self.assertIn(0, WMO_CATEGORIES_FR)
        self.assertIn(95, WMO_CATEGORIES_FR)


if __name__ == "__main__":
    unittest.main()
