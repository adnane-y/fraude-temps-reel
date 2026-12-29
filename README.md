# Détection de fraude bancaire en temps réel

Des transactions par carte arrivent en continu dans Kafka. Spark les note avec un modèle de machine learning, et les alertes apparaissent dans un tableau de bord environ deux secondes plus tard.

![Tableau de bord](tableau_de_bord.png)

```mermaid
flowchart LR
    CSV[Transactions réelles] --> P[Producteur] --> K[(Kafka)]
    K --> S[Spark Streaming<br/>contrôle + score]
    M[Modèle entraîné<br/>sur le passé] --> S
    S --> PG[(PostgreSQL)] --> T[Tableau de bord<br/>Streamlit]
```

## Résultats

Le modèle apprend sur les 24 premières heures. Le seuil d'alerte est réglé sur les 8 suivantes, et les 16 dernières sont rejouées dans Kafka à 1 000 transactions par seconde.

| Mesure sur le flux | Valeur |
|---|---:|
| Transactions traitées, sans perte | 122 282 |
| Fraudes détectées | 95 sur 136 (70 %) |
| Alertes justifiées | 95 sur 125 (76 %) |
| Délai médian entre Kafka et l'alerte | 2,4 s |
| Délai pour 95 % des alertes | 17,2 s |

Ces chiffres viennent de [`resultats.json`](resultats.json), produit par le workflow [Chaîne complète](.github/workflows/chaine-complete.yml) sur GitHub Actions.

## Données

[Credit Card Fraud Detection](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud) (ULB Machine Learning Group) : 284 807 transactions européennes réelles sur deux jours de septembre 2013, dont 492 fraudes. Les variables V1 à V28 ont été anonymisées par les auteurs.

## Lancer le projet

Il faut Docker, Python 3.11 ou plus, et Java 17 ou 21. Sous Windows, le plus simple est WSL.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait            # Kafka et PostgreSQL
python src/telecharger.py              # 150 Mo
python src/entrainer.py

python src/detecteur.py                          # terminal 1
streamlit run src/tableau_de_bord.py             # terminal 2
python src/producteur.py 1000                    # terminal 3

python src/evaluer.py                  # compare les alertes aux vraies fraudes
pytest
```

## Choix techniques

- **Découpage dans le temps.** Un tirage au hasard laisserait le modèle apprendre sur des transactions postérieures à celles qu'il doit juger.
- **Aire précision-rappel.** Avec 0,17 % de fraudes, un modèle qui ne détecte rien a 99,8 % d'exactitude.
- **Seuil métier.** Le seuil retenu détecte le plus de fraudes possible en gardant au moins 80 % d'alertes justifiées sur la validation.
- **Pas de doublon après une panne.** Spark rejoue le dernier lot. Chaque lot est écrit dans une seule transaction SQL avec des clés primaires, et un test vérifie que le rejouer ne change rien.
- **Pas de triche.** Le message Kafka ne contient pas la réponse (`Class`). Seul `evaluer.py` la connaît.
- **Messages illisibles.** Ils vont dans la table `rejets` au lieu d'arrêter le flux.

## Limites

- La précision passe de 80 % en validation à 76 % sur le flux : le seuil est réglé sur peu de fraudes, donc il est incertain.
- Deux versions ont été essayées sur le même flux. Sans pondération des classes, la validation choisissait le gradient boosting : 103 fraudes trouvées, mais 72 fausses alertes au lieu de 30. La version gardée est celle qui a la meilleure aire sur la validation (0,862 contre 0,856).
- Le jeu ne couvre que deux jours et ne contient pas d'identifiant de carte. On ne peut donc pas suivre les habitudes d'un client, ce que ferait un vrai système.
- Kafka et Spark tournent ici sur une seule machine.

Projet réalisé avec l'aide d'un assistant IA (Claude Code).
