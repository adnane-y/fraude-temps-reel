"""Compare les alertes de PostgreSQL aux vraies fraudes, inconnues du détecteur.

Usage : python src/evaluer.py
"""

import json

import pandas as pd

import base
from donnees import RACINE, charger, decouper


def mesurer(flux: pd.DataFrame, identifiants_alertes: set[int]) -> dict:
    alerte = flux["transaction_id"].isin(identifiants_alertes)
    fraude = flux["Class"] == 1
    trouvees = int((alerte & fraude).sum())
    return {
        "fraudes": int(fraude.sum()),
        "fraudes_detectees": trouvees,
        "alertes": int(alerte.sum()),
        "fausses_alertes": int((alerte & ~fraude).sum()),
        "precision": round(trouvees / max(int(alerte.sum()), 1), 3),
        "rappel": round(trouvees / max(int(fraude.sum()), 1), 3),
        "montant_fraude": round(float(flux.loc[fraude, "Amount"].sum()), 2),
        "montant_detecte": round(float(flux.loc[alerte & fraude, "Amount"].sum()), 2),
    }


def main() -> None:
    _, _, flux = decouper(charger())
    traitees = int(base.lire("SELECT coalesce(sum(nb_transactions), 0) AS n FROM activite")["n"][0])
    if traitees != len(flux):
        raise ValueError(f"{len(flux)} transactions envoyées mais {traitees} traitées")
    delais = base.lire("""
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM detectee_a - recue_a)) AS mediane,
               percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM detectee_a - recue_a)) AS p95
        FROM alertes
    """)
    resultats = {
        "validation": json.loads((RACINE / "data" / "validation.json").read_text()),
        "flux": {
            "transactions": traitees,
            "rejets": int(base.lire("SELECT count(*) AS n FROM rejets")["n"][0]),
            **mesurer(flux, set(base.lire("SELECT transaction_id FROM alertes")["transaction_id"])),
            "delai_median_s": round(float(delais["mediane"][0]), 2),
            "delai_p95_s": round(float(delais["p95"][0]), 2),
        },
    }
    texte = json.dumps(resultats, indent=2, ensure_ascii=False)
    (RACINE / "resultats.json").write_text(texte + "\n")
    print(texte)


if __name__ == "__main__":
    main()
