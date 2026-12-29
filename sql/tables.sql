-- La clé primaire empêche d'enregistrer deux fois la même alerte.
CREATE TABLE IF NOT EXISTS alertes (
    transaction_id  BIGINT PRIMARY KEY,
    horodatage      TIMESTAMP        NOT NULL,
    montant         NUMERIC(12, 2)   NOT NULL,
    score           DOUBLE PRECISION NOT NULL,
    recue_a         TIMESTAMPTZ      NOT NULL, -- arrivée dans Kafka
    detectee_a      TIMESTAMPTZ      NOT NULL  -- écriture de l'alerte
);

-- Messages illisibles ou incomplets, gardés pour comprendre le problème.
CREATE TABLE IF NOT EXISTS rejets (
    partition_kafka INT    NOT NULL,
    position_kafka  BIGINT NOT NULL,
    message         TEXT,
    PRIMARY KEY (partition_kafka, position_kafka)
);

-- Volumes par micro-lot et par heure. Un lot rejoué remplace ses propres lignes.
CREATE TABLE IF NOT EXISTS activite (
    lot             BIGINT         NOT NULL,
    heure           TIMESTAMP      NOT NULL,
    nb_transactions INT            NOT NULL,
    montant_total   NUMERIC(14, 2) NOT NULL,
    PRIMARY KEY (lot, heure)
);
