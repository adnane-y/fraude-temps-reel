"""Compare trois modèles, garde le meilleur et choisit le seuil d'alerte.

Usage : python src/entrainer.py
"""

import json

import joblib
import numpy as np
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_recall_curve
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from donnees import MODELE, RACINE, VARIABLES, charger, decouper

PRECISION_MINIMALE = 0.80  # au moins 4 alertes sur 5 doivent être de vraies fraudes


def modeles() -> dict:
    return {
        "Régression logistique": make_pipeline(
            StandardScaler(), LogisticRegression(class_weight="balanced", max_iter=1000)
        ),
        "Gradient boosting": HistGradientBoostingClassifier(
            learning_rate=0.05, max_leaf_nodes=15, l2_regularization=1.0, random_state=0
        ),
        "Forêt aléatoire": RandomForestClassifier(n_estimators=300, min_samples_leaf=2, n_jobs=-1, random_state=0),
    }


def choisir_seuil(y: np.ndarray, scores: np.ndarray, precision_minimale: float = PRECISION_MINIMALE) -> float:
    """Seuil qui détecte le plus de fraudes en gardant la précision demandée."""
    precision, rappel, seuils = precision_recall_curve(y, scores)
    possibles = np.flatnonzero(precision[:-1] >= precision_minimale)
    if len(possibles) == 0:
        raise ValueError("Aucun seuil n'atteint la précision demandée")
    return float(seuils[possibles[np.argmax(rappel[possibles])]])


def main() -> None:
    entrainement, validation, _ = decouper(charger())
    resultats, meilleur, meilleur_score = {}, None, -1.0
    for nom, modele in modeles().items():
        modele.fit(entrainement[VARIABLES].to_numpy(), entrainement["Class"])
        scores = modele.predict_proba(validation[VARIABLES].to_numpy())[:, 1]
        # Avec 0,17 % de fraudes, l'exactitude ne dit rien : on compare l'aire précision-rappel.
        resultats[nom] = round(average_precision_score(validation["Class"], scores), 3)
        print(f"{nom:<24} aire précision-rappel = {resultats[nom]}")
        if resultats[nom] > meilleur_score:
            seuil = choisir_seuil(validation["Class"].to_numpy(), scores)
            meilleur, meilleur_score = {"nom": nom, "modele": modele, "seuil": seuil}, resultats[nom]

    joblib.dump(meilleur, MODELE)
    print(f"Modèle retenu : {meilleur['nom']}, seuil {meilleur['seuil']:.6f}")
    (RACINE / "data" / "validation.json").write_text(
        json.dumps(
            {"aire_precision_rappel": resultats, "modele": meilleur["nom"], "seuil": round(meilleur["seuil"], 6)}
        )
    )


if __name__ == "__main__":
    main()
