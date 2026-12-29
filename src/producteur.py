"""Rejoue dans Kafka les 16 dernières heures de transactions, dans leur ordre réel.

Usage : python src/producteur.py [transactions par seconde, 2000 par défaut]
"""

import json
import sys
import time
from datetime import datetime, timedelta

import pandas as pd
from kafka import KafkaProducer

from donnees import VARIABLES, charger, decouper

SERVEUR, SUJET = "localhost:9092", "transactions"
DEBUT = datetime(2013, 9, 1)  # le jeu donne des secondes écoulées, pas la date exacte


def vers_message(ligne: dict) -> dict:
    """La réponse (`Class`) n'est jamais envoyée : le détecteur ne doit pas la connaître."""
    return {
        "transaction_id": int(ligne["transaction_id"]),
        "horodatage": (DEBUT + timedelta(seconds=float(ligne["Time"]))).isoformat(),
        **{v: float(ligne[v]) for v in VARIABLES},
    }


def envoyer(flux: pd.DataFrame, debit: int) -> None:
    producteur = KafkaProducer(
        bootstrap_servers=SERVEUR,
        enable_idempotence=True,  # un nouvel essai réseau ne crée pas de doublon
        linger_ms=20,
    )
    depart = time.monotonic()
    for i, ligne in enumerate(flux.to_dict("records"), start=1):
        producteur.send(SUJET, json.dumps(vers_message(ligne)).encode(), key=str(int(ligne["transaction_id"])).encode())
        if i % 200 == 0:
            time.sleep(max(0, i / debit - (time.monotonic() - depart)))
        if i % 20_000 == 0:
            print(f"{i} transactions envoyées", flush=True)
    producteur.flush()
    producteur.close()
    print(f"Fin : {len(flux)} transactions en {time.monotonic() - depart:.0f} s")


if __name__ == "__main__":
    envoyer(decouper(charger())[2], int(sys.argv[1]) if len(sys.argv) > 1 else 2000)
