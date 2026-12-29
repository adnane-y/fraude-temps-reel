import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg
import pytest
from pyspark.sql import SparkSession
from sklearn.linear_model import LogisticRegression

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import base
from detecteur import decoder, traiter_lot
from donnees import VARIABLES, decouper
from entrainer import choisir_seuil
from evaluer import mesurer
from producteur import vers_message

URL_TEST = os.environ.get("POSTGRES_TEST_URL")


def modele_sur_v1():
    """Un vrai modèle, entraîné pour que le score dépasse 0,5 quand V1 dépasse 0,5."""
    x = np.zeros((2, len(VARIABLES)))
    x[1, 0] = 1
    return LogisticRegression().fit(x, [0, 1])


def ligne(identifiant, v1=0.0, montant=10.0, temps=3600.0, classe=0):
    return {"transaction_id": identifiant, "Time": temps, **dict.fromkeys(VARIABLES, 0.0)} | {
        "V1": v1, "Amount": montant, "Class": classe
    }  # fmt: skip


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def messages(spark, textes):
    lignes = [(0, i, datetime(2026, 1, 1, 12, tzinfo=UTC), t.encode()) for i, t in enumerate(textes)]
    return spark.createDataFrame(lignes, "partition INT, offset BIGINT, timestamp TIMESTAMP, value BINARY")


def test_le_decoupage_respecte_le_temps():
    df = pd.DataFrame({"Time": [0, 24 * 3600 - 1, 24 * 3600, 32 * 3600 - 1, 32 * 3600]})
    assert [len(p) for p in decouper(df)] == [2, 2, 1]


def test_le_message_ne_contient_pas_la_reponse():
    message = vers_message(ligne(7, classe=1))
    assert "Class" not in message
    assert message["horodatage"] == "2013-09-01T01:00:00"


def test_le_seuil_garde_la_precision_demandee():
    y = np.array([0, 0, 1, 0, 1, 1])
    scores = np.array([0.1, 0.2, 0.3, 0.4, 0.8, 0.9])
    assert choisir_seuil(y, scores, 0.9) == 0.8
    assert choisir_seuil(y, scores, 0.7) == 0.3


def test_les_messages_invalides_sont_reperes(spark):
    incomplet = vers_message(ligne(2))
    del incomplet["V5"]
    textes = [json.dumps(vers_message(ligne(1))), json.dumps(incomplet), "pas du json"]
    resultat = {r.offset: r.valide for r in decoder(messages(spark, textes)).collect()}
    assert resultat == {0: True, 1: False, 2: False}


def test_mesures():
    flux = pd.DataFrame([ligne(1, montant=100, classe=1), ligne(2, montant=50, classe=1), ligne(3), ligne(4)])
    m = mesurer(flux, {1, 3})
    assert (m["precision"], m["rappel"], m["fausses_alertes"], m["montant_detecte"]) == (0.5, 0.5, 1, 100)


@pytest.mark.skipif(not URL_TEST, reason="définir POSTGRES_TEST_URL")
def test_un_lot_rejoue_ne_cree_pas_de_doublon(spark):
    with psycopg.connect(URL_TEST) as connexion:
        connexion.execute("DROP TABLE IF EXISTS alertes, rejets, activite")
    base.creer_tables(URL_TEST)
    textes = [json.dumps(vers_message(ligne(i, v1=v))) for i, v in ((1, 0.9), (2, 0.1), (3, 0.8))] + ["cassé"]
    for _ in range(2):
        traiter_lot(messages(spark, textes), 0, modele_sur_v1(), 0.5, URL_TEST)
    assert set(base.lire("SELECT transaction_id FROM alertes", URL_TEST)["transaction_id"]) == {1, 3}
    assert base.lire("SELECT nb_transactions, montant_total::int AS m FROM activite", URL_TEST).values.tolist() == [
        [3, 30]
    ]
    assert base.lire("SELECT message FROM rejets", URL_TEST)["message"].tolist() == ["cassé"]
    recue = base.lire("SELECT (recue_a AT TIME ZONE 'UTC')::text AS r FROM alertes LIMIT 1", URL_TEST)["r"][0]
    assert recue == "2026-01-01 12:00:00"
