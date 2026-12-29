"""Lecture du jeu de données et découpage dans le temps."""

from pathlib import Path

import pandas as pd

RACINE = Path(__file__).resolve().parent.parent
FICHIER = RACINE / "data" / "creditcard.csv"
MODELE = RACINE / "data" / "modele.joblib"

# V1 à V28 : composantes anonymisées par la banque. Amount : montant en euros.
VARIABLES = [f"V{i}" for i in range(1, 29)] + ["Amount"]

# Le jeu couvre 48 heures. On découpe dans le temps, jamais au hasard :
# en production, un modèle ne connaît que le passé.
FIN_ENTRAINEMENT = 24 * 3600
FIN_VALIDATION = 32 * 3600


def charger(chemin: Path = FICHIER) -> pd.DataFrame:
    df = pd.read_csv(chemin)
    df.insert(0, "transaction_id", range(len(df)))
    return df


def decouper(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Entraînement : jour 1. Validation : 8 h suivantes. Flux : 16 dernières heures."""
    entrainement = df[df["Time"] < FIN_ENTRAINEMENT]
    validation = df[(df["Time"] >= FIN_ENTRAINEMENT) & (df["Time"] < FIN_VALIDATION)]
    flux = df[df["Time"] >= FIN_VALIDATION]
    return entrainement, validation, flux
