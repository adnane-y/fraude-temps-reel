"""Tableau de bord des alertes.

Usage : streamlit run src/tableau_de_bord.py
"""

import streamlit as st

import base

st.set_page_config(page_title="Fraude en temps réel", layout="wide")
st.title("Détection de fraude en temps réel")


def nombre(valeur: float) -> str:
    return f"{valeur:,.0f}".replace(",", " ")


@st.fragment(run_every="3s")
def afficher() -> None:
    chiffres = base.lire("""
        SELECT (SELECT coalesce(sum(nb_transactions), 0) FROM activite) AS transactions,
               (SELECT count(*) FROM alertes) AS alertes,
               (SELECT coalesce(sum(montant), 0) FROM alertes) AS montant,
               (SELECT count(*) FROM rejets) AS rejets,
               (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM detectee_a - recue_a))
                  FROM alertes) AS delai
    """).iloc[0]
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Transactions analysées", nombre(chiffres["transactions"]))
    c2.metric("Alertes", nombre(chiffres["alertes"]))
    c3.metric("Montant en alerte", f"{nombre(chiffres['montant'])} €")
    c4.metric("Délai médian", "-" if not chiffres["delai"] else f"{float(chiffres['delai']):.1f} s".replace(".", ","))
    c5.metric("Messages rejetés", nombre(chiffres["rejets"]))

    heures = base.lire("""
        SELECT heure, sum(nb_transactions)::int AS transactions, coalesce(max(a.nb), 0)::int AS alertes
        FROM activite
        LEFT JOIN (SELECT date_trunc('hour', horodatage) AS heure, count(*) AS nb FROM alertes GROUP BY 1) a
            USING (heure)
        GROUP BY heure ORDER BY heure
    """)
    if heures.empty:
        st.info("En attente de transactions. Lancez le détecteur puis le producteur.")
        return
    gauche, droite = st.columns(2)
    gauche.subheader("Transactions par heure")
    gauche.bar_chart(heures, x="heure", y="transactions", x_label="", y_label="")
    droite.subheader("Alertes par heure")
    droite.bar_chart(heures, x="heure", y="alertes", x_label="", y_label="", color="#c0392b")

    st.subheader("Dernières alertes")
    dernieres = base.lire("""
        SELECT transaction_id, horodatage, montant::float AS montant
        FROM alertes ORDER BY horodatage DESC LIMIT 10
    """)
    st.dataframe(
        dernieres,
        hide_index=True,
        column_config={
            "transaction_id": st.column_config.NumberColumn("Transaction", format="%d"),
            "horodatage": st.column_config.DatetimeColumn("Heure", format="DD/MM HH:mm:ss"),
            "montant": st.column_config.NumberColumn("Montant", format="%.2f €"),
        },
    )


afficher()
