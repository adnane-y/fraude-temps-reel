"""Écritures PostgreSQL. Tout un micro-lot est écrit dans une seule transaction SQL."""

import os

import pandas as pd
import psycopg

from donnees import RACINE

URL = os.environ.get("POSTGRES_URL", "postgresql://fraude:fraude@localhost:5432/fraude")


def creer_tables(url: str = URL) -> None:
    with psycopg.connect(url) as connexion:
        connexion.execute((RACINE / "sql" / "tables.sql").read_text())


def lire(requete: str, url: str = URL) -> pd.DataFrame:
    with psycopg.connect(url) as connexion:
        curseur = connexion.execute(requete)
        return pd.DataFrame(curseur.fetchall(), columns=[c.name for c in curseur.description])


def enregistrer_lot(lot: int, alertes: list, rejets: list, activite: list, url: str = URL) -> None:
    """Après une panne, Spark rejoue le dernier lot : ces écritures donnent alors le même résultat."""
    with psycopg.connect(url) as connexion, connexion.cursor() as c:
        c.executemany(
            "INSERT INTO alertes VALUES (%s, %s, %s, %s, %s, clock_timestamp()) ON CONFLICT DO NOTHING", alertes
        )
        c.executemany("INSERT INTO rejets VALUES (%s, %s, %s) ON CONFLICT DO NOTHING", rejets)
        c.execute("DELETE FROM activite WHERE lot = %s", (lot,))
        c.executemany("INSERT INTO activite VALUES (%s, %s, %s, %s)", [(lot, *ligne) for ligne in activite])
