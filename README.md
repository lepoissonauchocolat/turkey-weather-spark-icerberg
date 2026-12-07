# INF 438 — Pipeline météorologique avec Apache Spark, PySpark et Apache Iceberg

Pipeline ETL batch et temps quasi réel reproduisant et mettant à l'épreuve les résultats de l'article :
> I. Borodii, I. Fedorovych, H. Osukhivska, D. Velychko et R. Butsii, *Comparative analysis of large data processing in Apache Spark using Java, Python and Scala*, CITI'2025, arXiv:2510.19012.

---

## 1. Pile logicielle (versions figées)

Toutes les versions sont fixées dans [`Dockerfile`](Dockerfile), [`docker-compose.yml`](docker-compose.yml) et [`requirements.txt`](requirements.txt) afin de garantir une reconstruction complète sans intervention manuelle :

| Composant | Version figée | Rôle |
| --- | --- | --- |
| Image de base | `apache/spark:3.5.1-scala2.12-java11-python3-ubuntu` | Apache Spark 3.5.1, Scala 2.12, Java 11, Python 3.8 |
| PySpark | `3.5.1` (intégré `/opt/spark/python`) | API Python pour Spark SQL & Structured Streaming |
| Apache Iceberg Runtime | `1.7.1` (`iceberg-spark-runtime-3.5_2.12`) | Format de tables analytiques partitionnées & transactions ACID |
| Pandas / PyArrow / NumPy | `2.0.3` / `16.1.0` / `1.24.4` | Export analytique & support `pandas_udf` (étape F) |
| Matplotlib / Seaborn | `3.7.5` / `0.13.2` | Génération des 5 visualisations (PNG 300 DPI + PDF) |
| Requests / python-dotenv | `2.32.3` / `1.0.1` | Collecte APIs Open-Meteo et OpenWeatherMap |

---

## 2. Organisation du dépôt et répartition du travail (binôme)

Projet réalisé en binôme :
- **Membre 1 (Étapes B, C, D, E + Infrastructure Docker)** : collecte des données (B1/B2), nettoyage et stockage Apache Iceberg (C), analyses Spark SQL et visualisations (D), traitement par micro-lots Structured Streaming (E).
- **Membre 2 (Étapes A, F, G)** : analyse critique de l'article (A), protocole de mesure et reproduction des expériences (F : sérialisation natif/`udf`/`pandas_udf`, `broadcast`, volume 1 an vs 5 ans, GC Time via Spark UI), vérifications automatisées et comparaison chiffrée avec l'article (G).

### Arborescence

```text
.
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── README.md
├── donnees/
│   ├── reference/villes_turquie.csv       # 81 chefs-lieux de provinces turques
│   └── brut/open_meteo/                   # CSV horaires 2020–2024 (étape B1)
├── flux/
│   ├── entree/                            # Fichiers JSON OpenWeatherMap (étape B2)
│   └── checkpoint/                        # Point de reprise Structured Streaming (étape E)
├── warehouse/                             # Catalogue Apache Iceberg `local.meteo.*`
├── resultats/
│   ├── analyses/                          # Tableaux CSV et bilans JSON (étapes B, C, D)
│   ├── visualisations/                    # 5 figures PNG et PDF (étape D)
│   └── mesures/                           # Tableau de mesures (.csv / .xlsx, étape F)
├── echantillons/                          # Échantillons légers versionnés (Livrable 3)
└── src/
    ├── commun/
    │   ├── config.py                      # Chemins, tables imposées, seuils justifiés
    │   ├── spark_session.py               # SparkSession + catalogue Iceberg `local`
    │   ├── schemas.py                     # Schémas explicites (StructType)
    │   └── nettoyage.py                   # Fonction de nettoyage unique (C, E, F)
    ├── collecte/
    │   ├── collecte_open_meteo.py         # Étape B1
    │   ├── collecte_openweathermap.py     # Étape B2
    │   └── rapport_collecte.py            # Réponses chiffrées étape B + échantillons
    ├── nettoyage/
    │   └── pipeline_nettoyage.py          # Étape C (villes, meteo_horaire, meteo_horaire_villes)
    ├── analyses/
    │   ├── analyses_spark_sql.py          # Étape D (requêtes Spark SQL)
    │   └── visualisations.py              # Étape D (5 visualisations)
    ├── streaming/
    │   └── pipeline_streaming.py          # Étape E (Structured Streaming -> meteo_temps_reel)
    └── tests/
        └── test_logique.py                # Tests unitaires (référentiel, unités, seuils)
```

---

## 3. Installation de Docker (Windows + WSL2 / macOS / Linux)

1. **Windows** : installez [Docker Desktop for Windows](https://www.docker.com/products/docker-desktop/) avec le backend **WSL 2**.
2. Ouvrez **Docker Desktop → Settings → Resources → WSL Integration**, activez votre distribution WSL (ex. Ubuntu), puis cliquez sur **Apply & Restart**.
3. Vérifiez dans votre terminal :
   ```bash
   docker --version
   docker compose version
   ```

---

## 4. Configuration initiale

1. Créez le fichier `.env` à partir du modèle (ne jamais versionner `.env`) :
   ```bash
   cp .env.example .env
   ```
2. Ouvrez `.env` et renseignez votre clé gratuite **OpenWeatherMap** (API *Current Weather Data* `/data/2.5/weather`, **pas** One Call 3.0) :
   ```env
   OPENWEATHERMAP_API_KEY=votre_cle_ici
   ```
3. Construisez et démarrez le conteneur Spark + Apache Iceberg :
   ```bash
   docker compose build
   docker compose up -d spark
   ```
4. Exécutez les tests unitaires de vérification :
   ```bash
   docker compose exec spark pytest -v
   ```

---

## 5. Exécution pas à pas du pipeline (Étapes B → E)

### Étape B1 — Collecte historique Open-Meteo (81 provinces, 2020–2024)

```bash
docker compose exec spark python3 -m src.collecte.collecte_open_meteo --delay 1.5
```
- Reprend automatiquement là où elle s'est arrêtée en cas d'interruption (les CSV déjà téléchargés sont ignorés ; passez `--force` pour tout retélécharger).
- Enregistre un fichier CSV par province dans `donnees/brut/open_meteo/` (81 fichiers, ~3,55 millions de lignes horaires) ainsi que les écarts de coordonnées dans `donnees/brut/open_meteo/_metadonnees_b1.json`.

### Étape B2 — Collecte temps quasi réel OpenWeatherMap (12 villes, ≥ 3 heures)

Test rapide d'un cycle unique pour vérifier la clé API :
```bash
docker compose exec spark python3 -m src.collecte.collecte_openweathermap --once
```

Lancement complet (1 cycle toutes les 12 minutes pendant 3 heures = 16 cycles × 12 villes = 192 fichiers JSON dans `flux/entree/`) :
```bash
docker compose --profile streaming up -d collecteur-owm
docker compose logs -f collecteur-owm
```

### Synthèse chiffrée de l'étape B et génération des échantillons

```bash
docker compose exec spark python3 -m src.collecte.rapport_collecte
```
Produit `resultats/analyses/rapport_etape_b.json` (nombre de lignes, volumes disque, unités brutes des APIs et statistiques d'écart de coordonnées) ainsi que les échantillons versionnables dans `echantillons/`.

### Étape C — Nettoyage Spark et création des tables Apache Iceberg

```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --master local[4] --driver-memory 2g \
  /app/src/nettoyage/pipeline_nettoyage.py
```
*(Astuce WSL2 : si votre VM WSL2 dispose de 4 Go de RAM, utilisez `--driver-memory 1536m`. Sur une machine avec ≥ 16 Go de RAM, vous pouvez passer à `--master local[8] --driver-memory 4g`.)*
Crée les tables imposées dans le catalogue Iceberg `local.meteo` (`warehouse/meteo/`) :
- `local.meteo.villes` : 81 chefs-lieux de provinces turques.
- `local.meteo.meteo_horaire` : mesures nettoyées et enrichies, partitionnées par `date_mesure`.
- `local.meteo.meteo_horaire_villes` : mesures jointes à `villes` sur `ville_id` (zéro perte contrairement à une jointure exacte sur les coordonnées API), partitionnées par `date_mesure` puis `ville`.

Le bilan complet (lignes brutes, nulles, doublons, aberrantes, perte évitée sur la jointure, répartition des catégories) est écrit dans `resultats/analyses/rapport_etape_c.json`.

### Étape D — Analyses Spark SQL et 5 visualisations

```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --master local[4] --driver-memory 2g \
  /app/src/analyses/analyses_spark_sql.py

docker compose exec spark python3 -m src.analyses.visualisations
```
- Tableaux Spark SQL exportés dans `resultats/analyses/`.
- 5 visualisations haute résolution (`.png` 300 DPI + `.pdf`) générées dans `resultats/visualisations/` :
  1. `01_carte_thermique_villes` (+ `01b_carte_thermique_81_villes` en annexe)
  2. `02_barres_temperatures_moyennes`
  3. `03_repartition_conditions_meteo`
  4. `04_evolution_temperatures_temps`
  5. `05_matrice_correlation`

### Étape E — Traitement par micro-lots (Structured Streaming)

**Mode continu** (en parallèle de `collecteur-owm`) :
```bash
docker compose --profile streaming up -d streaming-spark
docker compose logs -f streaming-spark
```

**Mode rattrapage / test de reprise (`--available-now`)** :
```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --master local[4] --driver-memory 2g \
  /app/src/streaming/pipeline_streaming.py --available-now --afficher-resultat
```
Relancez cette commande après ajout de nouveaux fichiers dans `flux/entree/` : grâce au point de reprise `flux/checkpoint/` et au `MERGE INTO` Iceberg idempotent, aucun fichier n'est perdu ni compté deux fois dans `local.meteo.meteo_temps_reel`.

---

## 6. Justification des choix métier et techniques

### Seuils de validation de cohérence (`src/commun/config.py`)
- **Température (`[-50, +55] °C`)** : encadre les records historiques officiels du Service météorologique turc (MGM) : −46,4 °C (Çaldıran/Van, 1990) et +49,5 °C (Sarıcakaya/Eskişehir, 2023).
- **Humidité relative (`[0, 100] %`)** : bornes physiques exactes.
- **Pression de surface (`[750, 1060] hPa`)** : la variable collectée étant `surface_pressure` (et non la pression réduite au niveau de la mer), les chefs-lieux d'altitude d'Anatolie orientale (Erzurum ~1 890 m, Kars ~1 768 m, Van ~1 725 m) ont une pression normale autour de 800–830 hPa ; une borne basse de 750 hPa évite d'écarter à tort ces provinces.
- **Vitesse du vent (`[0, 250] km/h`) et direction (`[0, 360] °`)** : exclut les valeurs négatives ou pics capteurs impossibles.

### Seuils de catégorie thermique (`Froid` / `Tempéré` / `Chaud`)
- **Froid** : $T < 10\text{ °C}$ (seuil hivernal / besoin de chauffage).
- **Tempéré** : $10\text{ °C} \le T < 25\text{ °C}$ (plage de confort thermique modéré).
- **Chaud** : $T \ge 25\text{ °C}$ (seuil météorologique OMM/MGM d'un « jour d'été »).

### Définition « villes côtières » vs « villes de l'intérieur »
La colonne `est_cotiere` identifie les **15 chefs-lieux situés directement sur le littoral** (climat maritime : Antalya, Çanakkale, Giresun, İstanbul, İzmir, Kocaeli, Mersin, Ordu, Rize, Samsun, Sinop, Tekirdağ, Trabzon, Yalova, Zonguldak), par opposition aux 66 chefs-lieux situés à l'intérieur des terres (y compris les chefs-lieux montagneux de provinces côtières comme Kastamonu ou Artvin).

### Prévention de la perte de lignes à la jointure
Open-Meteo renvoie les coordonnées du point de grille ERA5 le plus proche, qui diffèrent légèrement des coordonnées de `villes_turquie.csv`. Une jointure exacte sur `(latitude, longitude)` comme dans l'article entraîne une perte massive de lignes. Le collecteur B1 conserve l'identifiant `ville_id` de la ville demandée ainsi que les deux paires de coordonnées (`lat_demandee`/`lng_demandee` et `lat_api`/`lng_api`), permettant à la fois de mesurer la perte qu'aurait provoquée l'approche de l'article et d'assurer une jointure sans perte.

---

## 7. Interface pour les étapes F et G (partenaire)

Les modules partagés dans `src/commun/` sont directement réutilisables pour les expériences et vérifications :
- **Session Spark & Iceberg** : `from src.commun.spark_session import creer_spark_session` (accepte `extra_configs={"spark.sql.autoBroadcastJoinThreshold": "-1"}` pour la variante 2 sans `broadcast()`).
- **Spark UI (relevé du `GC Time`)** : accessible sur `http://localhost:4040` pendant l'exécution d'un job.
- **Schémas et nettoyage de référence** : `SCHEMA_VILLES`, `SCHEMA_OPEN_METEO`, `standardiser_open_meteo`, `normaliser_unites_et_categorie` (implémentation Spark intégrée à comparer avec `udf` et `pandas_udf` à l'étape F, variante 1).
- **Bonus Scala (étape F)** : `spark-shell` est déjà prêt avec Apache Iceberg 1.7.1 dans le conteneur :
  ```bash
  docker compose exec spark /opt/spark/bin/spark-shell --master local[*]
  ```
- **Tables Iceberg à vérifier à l'étape G** : `local.meteo.villes`, `local.meteo.meteo_horaire`, `local.meteo.meteo_horaire_villes`, `local.meteo.meteo_temps_reel` (et `local.meteo.meteo_temps_reel_mesures`).
