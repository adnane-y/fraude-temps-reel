"""Télécharge les transactions réelles par carte (ULB Machine Learning Group, septembre 2013).

Usage : python src/telecharger.py
"""

import urllib.request

from donnees import FICHIER, charger

URL = "https://storage.googleapis.com/download.tensorflow.org/data/creditcard.csv"  # copie hébergée par TensorFlow
LIGNES, FRAUDES = 284_807, 492  # valeurs publiées par les auteurs


def main() -> None:
    if not FICHIER.exists():
        FICHIER.parent.mkdir(parents=True, exist_ok=True)
        temporaire = FICHIER.with_suffix(".part")
        urllib.request.urlretrieve(URL, temporaire)
        temporaire.rename(FICHIER)
    df = charger()
    if (len(df), df["Class"].sum()) != (LIGNES, FRAUDES):
        raise ValueError(f"Fichier incomplet : {len(df)} lignes, {df['Class'].sum()} fraudes")
    print(f"{len(df)} transactions, dont {df['Class'].sum()} fraudes ({df['Class'].mean():.3%})")


if __name__ == "__main__":
    main()
