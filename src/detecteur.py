"""Lit Kafka avec Spark Structured Streaming, note chaque transaction et enregistre les alertes.

Usage : python src/detecteur.py            tourne en continu
        python src/detecteur.py --une-fois traite ce qui est dans Kafka puis s'arrête
"""

import sys

import joblib
import numpy as np
import pandas as pd
import pyspark
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import base
from donnees import MODELE, RACINE, VARIABLES

SERVEUR, SUJET = "localhost:9092", "transactions"
SCHEMA = "transaction_id BIGINT, horodatage TIMESTAMP, " + ", ".join(f"{v} DOUBLE" for v in VARIABLES)


def creer_session() -> SparkSession:
    return (
        SparkSession.builder.appName("fraude")
        .master("local[*]")
        .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def decoder(messages: DataFrame) -> DataFrame:
    """Convertit le JSON en colonnes. `valide` est faux s'il manque une seule valeur."""
    lu = messages.withColumn("message", F.col("value").cast("string")).withColumn("t", F.from_json("message", SCHEMA))
    complet = F.lit(True)
    for champ in ["transaction_id", "horodatage", *VARIABLES]:
        complet = complet & F.col(f"t.{champ}").isNotNull()
    return lu.select(
        "partition", "offset", "timestamp", "message", F.coalesce(complet, F.lit(False)).alias("valide"), "t.*"
    )


def noter(transactions: DataFrame, modele) -> DataFrame:
    """Ajoute le score de fraude. Le modèle est envoyé une fois à chaque processus Spark."""
    partage = transactions.sparkSession.sparkContext.broadcast(modele)

    @F.pandas_udf("double")
    def score(*colonnes: pd.Series) -> pd.Series:
        return pd.Series(partage.value.predict_proba(np.column_stack(colonnes))[:, 1])

    return transactions.withColumn("score", score(*VARIABLES))


def traiter_lot(messages: DataFrame, lot: int, modele, seuil: float, url: str = base.URL) -> None:
    decode = decoder(messages).persist()
    valides = decode.where("valide")
    alertes = noter(valides, modele).where(F.col("score") >= seuil)
    activite = valides.groupBy(F.date_trunc("hour", "horodatage").alias("heure")).agg(
        F.count("*"), F.sum(F.col("Amount").cast("decimal(14,2)"))
    )
    base.enregistrer_lot(
        lot,
        # isoformat + Z : l'heure Kafka est en UTC, quel que soit le fuseau de la machine.
        alertes.select(
            "transaction_id",
            F.date_format("horodatage", "yyyy-MM-dd HH:mm:ss"),
            "Amount",
            "score",
            F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss.SSSX"),
        ).collect(),
        decode.where("NOT valide").select("partition", "offset", "message").collect(),
        activite.withColumn("heure", F.date_format("heure", "yyyy-MM-dd HH:mm:ss")).collect(),
        url,
    )
    decode.unpersist()


def main() -> None:
    choix = joblib.load(MODELE)
    # Une forêt entraînée avec n_jobs=-1 lancerait trop de fils dans chaque processus Spark.
    if hasattr(choix["modele"], "n_jobs"):
        choix["modele"].n_jobs = 1
    base.creer_tables()
    spark = creer_session()
    spark.sparkContext.setLogLevel("ERROR")
    flux = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", SERVEUR)
        .option("subscribe", SUJET)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 20_000)  # évite un premier lot géant après un arrêt
        .load()
    )
    ecriture = flux.writeStream.option("checkpointLocation", str(RACINE / "data" / "checkpoint")).foreachBatch(
        lambda messages, lot: traiter_lot(messages, lot, choix["modele"], choix["seuil"])
    )
    if "--une-fois" in sys.argv:
        ecriture = ecriture.trigger(availableNow=True)
    requete = ecriture.start()
    print("Détecteur prêt", flush=True)
    requete.awaitTermination()


if __name__ == "__main__":
    main()
