"""Étape D (partie 2) — Génération des 5 visualisations Matplotlib / Seaborn.

Lit les résultats exportés par `analyses_spark_sql.py` dans `resultats/analyses/`
et génère les 5 figures imposées en haute résolution (PNG 300 DPI + PDF vectoriel)
dans `resultats/visualisations/` :
1. Carte thermique des températures par ville (`01_carte_thermique_villes.*`)
2. Graphique en barres des températures moyennes (`02_barres_temperatures_moyennes.*`)
3. Diagramme circulaire de la répartition des conditions météo (`03_repartition_conditions_meteo.*`)
4. Graphique de l'évolution des températures dans le temps (`04_evolution_temperatures_temps.*`)
5. Matrice de corrélation des variables météorologiques (`05_matrice_correlation.*`)
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns

from src.commun.config import DIR_ANALYSES, DIR_VISUALISATIONS

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("visualisations")

MOIS_FR = ["Jan", "Fév", "Mar", "Avr", "Mai", "Juin", "Juil", "Août", "Sep", "Oct", "Nov", "Déc"]


def configurer_style() -> None:
    sns.set_theme(style="whitegrid", context="notebook", font="DejaVu Sans")
    plt.rcParams.update(
        {
            "figure.facecolor": "white",
            "axes.facecolor": "white",
            "axes.titlesize": 13,
            "axes.titleweight": "bold",
            "axes.labelsize": 11,
            "xtick.labelsize": 9.5,
            "ytick.labelsize": 9.5,
            "legend.fontsize": 9.5,
            "savefig.bbox": "tight",
        }
    )


def enregistrer_figure(fig: plt.Figure, nom_base: str) -> None:
    DIR_VISUALISATIONS.mkdir(parents=True, exist_ok=True)
    chemin_png = DIR_VISUALISATIONS / f"{nom_base}.png"
    chemin_pdf = DIR_VISUALISATIONS / f"{nom_base}.pdf"
    fig.savefig(chemin_png, dpi=300)
    fig.savefig(chemin_pdf)
    plt.close(fig)
    logger.info("Visualisation enregistrée : %s (.png et .pdf)", nom_base)


def generer_carte_thermique(dir_analyses: Path) -> None:
    """1. Carte thermique des températures moyennes mensuelles par ville."""
    df = pd.read_csv(dir_analyses / "heatmap_mensuelle_par_ville.csv")

    # Sélection de 21 villes représentatives (les 3 plus peuplées de chacune des 7 régions)
    top_villes = (
        df[["ville", "region", "population"]]
        .drop_duplicates()
        .sort_values(["region", "population"], ascending=[True, False])
        .groupby("region", as_index=False)
        .head(3)
    )
    df_sel = df[df["ville"].isin(top_villes["ville"])].copy()

    pivot = df_sel.pivot(index="ville", columns="mois", values="temp_moy_c")
    # Tri des villes par température moyenne annuelle décroissante pour une lecture immédiate
    ordre_villes = pivot.mean(axis=1).sort_values(ascending=False).index
    pivot = pivot.loc[ordre_villes]
    pivot.columns = [MOIS_FR[m - 1] for m in pivot.columns]

    fig, ax = plt.subplots(figsize=(12, 8.5))
    sns.heatmap(
        pivot,
        annot=True,
        fmt=".1f",
        cmap="RdYlBu_r",
        center=14.0,
        linewidths=0.5,
        cbar_kws={"label": "Température moyenne (°C)"},
        ax=ax,
    )
    ax.set_title("Carte thermique des températures moyennes mensuelles (21 villes représentatives, 2020–2024)")
    ax.set_xlabel("Mois de l'année")
    ax.set_ylabel("Ville (classées par température annuelle moyenne)")
    enregistrer_figure(fig, "01_carte_thermique_villes")

    # Bonus annexe : version complète des 81 villes
    pivot_81 = df.pivot(index="ville", columns="mois", values="temp_moy_c")
    pivot_81 = pivot_81.loc[pivot_81.mean(axis=1).sort_values(ascending=False).index]
    pivot_81.columns = [MOIS_FR[m - 1] for m in pivot_81.columns]

    fig81, ax81 = plt.subplots(figsize=(12, 22))
    sns.heatmap(
        pivot_81,
        annot=False,
        cmap="RdYlBu_r",
        center=14.0,
        linewidths=0.2,
        cbar_kws={"label": "Température moyenne (°C)"},
        ax=ax81,
    )
    ax81.set_title("Carte thermique des températures moyennes mensuelles — 81 provinces turques (2020–2024)")
    ax81.set_xlabel("Mois de l'année")
    ax81.set_ylabel("Chef-lieu de province")
    enregistrer_figure(fig81, "01b_carte_thermique_81_villes")


def generer_barres_temperatures(dir_analyses: Path) -> None:
    """2. Graphique en barres des températures moyennes (extrêmes + régions)."""
    df_villes = pd.read_csv(dir_analyses / "stats_descriptives_par_ville.csv")
    df_regions = pd.read_csv(dir_analyses / "comparaison_regions.csv")

    if len(df_villes) > 20:
        top10_chaudes = df_villes.nlargest(10, "temp_moy_c")
        top10_froides = df_villes.nsmallest(10, "temp_moy_c").sort_values("temp_moy_c", ascending=False)
        df_ext = pd.concat([top10_chaudes, top10_froides], ignore_index=True)
        couleurs_ext = ["#d73027"] * len(top10_chaudes) + ["#4575b4"] * len(top10_froides)
        ligne_sep = len(top10_chaudes) - 0.5
        titre_gauche = "Top 10 villes les plus chaudes vs plus froides"
    else:
        df_ext = df_villes.sort_values("temp_moy_c", ascending=False).reset_index(drop=True)
        couleurs_ext = sns.color_palette("coolwarm_r", n_colors=len(df_ext))
        ligne_sep = None
        titre_gauche = f"Température moyenne par ville ({len(df_ext)} villes)"

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(15, 7.5), gridspec_kw={"width_ratios": [1.3, 1.0]})

    # Panneau gauche : 10 plus chaudes et 10 plus froides
    y_pos = np.arange(len(df_ext))
    ax1.barh(y_pos, df_ext["temp_moy_c"], color=couleurs_ext, alpha=0.9, edgecolor="white")
    ax1.set_yticks(y_pos)
    ax1.set_yticklabels(df_ext["ville"])
    ax1.invert_yaxis()
    if ligne_sep is not None:
        ax1.axhline(ligne_sep, color="#555555", linestyle="--", linewidth=1)
    for i, val in enumerate(df_ext["temp_moy_c"]):
        ax1.text(val + 0.3, i, f"{val:.1f} °C", va="center", fontsize=8.5)
    ax1.set_xlim(0, df_ext["temp_moy_c"].max() + 3.5)
    ax1.set_xlabel("Température moyenne annuelle (°C)")
    ax1.set_title(titre_gauche)

    # Panneau droit : comparaison des 7 régions
    df_reg_tri = df_regions.sort_values("temp_moy_c", ascending=False)
    palette_reg = sns.color_palette("coolwarm_r", n_colors=len(df_reg_tri))
    bars = ax2.barh(df_reg_tri["region"], df_reg_tri["temp_moy_c"], color=palette_reg, edgecolor="white")
    ax2.invert_yaxis()
    for bar, val, std in zip(bars, df_reg_tri["temp_moy_c"], df_reg_tri["temp_ecart_type_c"]):
        ax2.text(
            val + 0.3,
            bar.get_y() + bar.get_height() / 2,
            f"{val:.1f} °C (σ={std:.1f})",
            va="center",
            fontsize=8.5,
        )
    ax2.set_xlim(0, df_reg_tri["temp_moy_c"].max() + 6.5)
    ax2.set_xlabel("Température moyenne (°C)")
    ax2.set_title("Température moyenne par région géographique")

    fig.suptitle("Températures moyennes en Turquie (2020–2024)", fontsize=15, fontweight="bold", y=1.02)
    plt.tight_layout()
    enregistrer_figure(fig, "02_barres_temperatures_moyennes")


def generer_diagramme_conditions(dir_analyses: Path) -> None:
    """3. Diagramme circulaire de la répartition des conditions météorologiques."""
    df = pd.read_csv(dir_analyses / "repartition_conditions_meteo.csv")

    # Regroupe les catégories très minoritaires (< 2 %) pour garantir une lisibilité irréprochable
    seuil_pct = 2.0
    majeures = df[df["part_pct"] >= seuil_pct].copy()
    mineures = df[df["part_pct"] < seuil_pct]
    if not mineures.empty:
        autres_row = pd.DataFrame(
            [
                {
                    "condition_meteo": "Autres (brouillard, neige, orage…)",
                    "nb_mesures": int(mineures["nb_mesures"].sum()),
                    "part_pct": round(float(mineures["part_pct"].sum()), 2),
                }
            ]
        )
        df_plot = pd.concat([majeures, autres_row], ignore_index=True)
    else:
        df_plot = majeures

    couleurs = sns.color_palette("Set2", n_colors=len(df_plot))
    fig, ax = plt.subplots(figsize=(10.5, 6.5))
    wedges, _, autotexts = ax.pie(
        df_plot["nb_mesures"],
        autopct=lambda p: f"{p:.1f} %" if p >= 3.0 else "",
        startangle=140,
        colors=couleurs,
        pctdistance=0.76,
        wedgeprops={"width": 0.48, "edgecolor": "white", "linewidth": 1.8},
    )
    for t in autotexts:
        t.set_fontsize(9.5)
        t.set_fontweight("bold")

    legendes = [
        f"{row['condition_meteo']} — {row['part_pct']:.1f} % ({int(row['nb_mesures']):,})".replace(
            f"({int(row['nb_mesures']):,})", f"({int(row['nb_mesures']):,})".replace(",", " ")
        )
        for _, row in df_plot.iterrows()
    ]
    ax.legend(
        wedges,
        legendes,
        title="Conditions météorologiques (codes WMO)",
        loc="center left",
        bbox_to_anchor=(1.0, 0.5),
        frameon=True,
    )
    ax.set_title("Répartition des conditions météorologiques en Turquie (81 villes, 2020–2024)")
    enregistrer_figure(fig, "03_repartition_conditions_meteo")


def generer_evolution_temporelle(dir_analyses: Path) -> None:
    """4. Évolution des températures dans le temps (mensuelle 2020–2024 + cycle journalier)."""
    df_global = pd.read_csv(dir_analyses / "evolution_mensuelle_globale.csv")
    df_villes = pd.read_csv(dir_analyses / "evolution_mensuelle_villes_selection.csv")
    df_jour = pd.read_csv(dir_analyses / "evolution_journaliere_horaire.csv")

    df_global["date"] = pd.to_datetime(df_global["annee_mois"] + "-01")
    df_villes["date"] = pd.to_datetime(df_villes["annee_mois"] + "-01")

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(13, 9.5), gridspec_kw={"height_ratios": [1.45, 1.0]})

    # Panneau supérieur : évolution mensuelle 2020–2024
    palette_villes = {
        "Antalya": "#d73027",
        "İzmir": "#fc8d59",
        "İstanbul": "#4575b4",
        "Trabzon": "#1b9e77",
        "Ankara": "#7570b3",
        "Erzurum": "#313695",
    }
    for ville, grp in df_villes.groupby("ville"):
        grp_tri = grp.sort_values("date")
        ax1.plot(
            grp_tri["date"],
            grp_tri["temp_moy_c"],
            label=ville,
            linewidth=1.8,
            color=palette_villes.get(ville),
        )
    ax1.plot(
        df_global["date"],
        df_global["temp_moy_c"],
        label="Moyenne nationale (81 villes)",
        color="black",
        linestyle="--",
        linewidth=2.2,
    )
    ax1.axhline(0, color="#888888", linewidth=0.8, linestyle=":")
    ax1.set_title("Évolution mensuelle des températures moyennes (2020–2024)")
    ax1.set_ylabel("Température moyenne (°C)")
    ax1.set_xlabel("Date")
    ax1.legend(ncol=4, loc="upper center", bbox_to_anchor=(0.5, -0.14), frameon=True)

    # Panneau inférieur : cycle diurne (0h–23h UTC) Côtière vs Intérieure
    couleurs_type = {"Côtière": "#1f78b4", "Intérieure": "#e31a1c"}
    for t_ville, grp in df_jour.groupby("type_ville"):
        grp_tri = grp.sort_values("heure_utc")
        ax2.plot(
            grp_tri["heure_utc"],
            grp_tri["temp_moy_c"],
            marker="o",
            linewidth=2.2,
            label=f"Villes {t_ville.lower()}s",
            color=couleurs_type.get(t_ville),
        )
    ax2.set_xticks(range(0, 24, 2))
    ax2.set_xticklabels([f"{h:02d}h" for h in range(0, 24, 2)])
    ax2.set_title("Profil thermique journalier moyen (00h–23h UTC) : littoral vs intérieur")
    ax2.set_xlabel("Heure (UTC)")
    ax2.set_ylabel("Température moyenne (°C)")
    ax2.legend(loc="upper left", frameon=True)

    plt.tight_layout()
    enregistrer_figure(fig, "04_evolution_temperatures_temps")


def generer_matrice_correlation(dir_analyses: Path) -> None:
    """5. Matrice de corrélation des variables météorologiques."""
    matrice = pd.read_csv(dir_analyses / "matrice_correlation.csv", index_col=0)

    fig, ax = plt.subplots(figsize=(8.6, 6.6))
    sns.heatmap(
        matrice,
        annot=True,
        fmt=".3f",
        cmap="coolwarm",
        vmin=-1.0,
        vmax=1.0,
        center=0.0,
        square=True,
        linewidths=1.0,
        cbar_kws={"label": "Coefficient de corrélation de Pearson (r)", "shrink": 0.85},
        ax=ax,
    )
    ax.set_title("Matrice de corrélation des variables météorologiques (2020–2024)", pad=18)
    plt.xticks(rotation=20, ha="right")
    plt.yticks(rotation=0)
    enregistrer_figure(fig, "05_matrice_correlation")


def main() -> int:
    configurer_style()

    fichiers_requis = [
        "heatmap_mensuelle_par_ville.csv",
        "stats_descriptives_par_ville.csv",
        "comparaison_regions.csv",
        "repartition_conditions_meteo.csv",
        "evolution_mensuelle_globale.csv",
        "evolution_mensuelle_villes_selection.csv",
        "evolution_journaliere_horaire.csv",
        "matrice_correlation.csv",
    ]
    manquants = [f for f in fichiers_requis if not (DIR_ANALYSES / f).exists()]
    if manquants:
        logger.error(
            "Fichiers d'analyse manquants dans %s : %s. "
            "Exécutez d'abord `src/analyses/analyses_spark_sql.py`.",
            DIR_ANALYSES,
            manquants,
        )
        return 1

    generer_carte_thermique(DIR_ANALYSES)
    generer_barres_temperatures(DIR_ANALYSES)
    generer_diagramme_conditions(DIR_ANALYSES)
    generer_evolution_temporelle(DIR_ANALYSES)
    generer_matrice_correlation(DIR_ANALYSES)

    logger.info("Toutes les visualisations ont été générées dans %s.", DIR_VISUALISATIONS)
    return 0


if __name__ == "__main__":
    sys.exit(main())
