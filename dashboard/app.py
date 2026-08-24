import os

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine

st.set_page_config(page_title="Airline Loyalty - Campagne 2018", layout="wide")


@st.cache_resource
def get_engine():
    url = (
        f"postgresql+psycopg2://{os.environ['PGUSER']}:{os.environ['PGPASSWORD']}"
        f"@{os.environ['PGHOST']}:{os.environ['PGPORT']}/{os.environ['PGDATABASE']}"
    )
    return create_engine(url)


@st.cache_data(ttl=300)
def load(table: str, schema: str = "gold") -> pd.DataFrame:
    engine = get_engine()
    return pd.read_sql(f"SELECT * FROM {schema}.{table}", engine)


st.title("✈️ Programme de fidélité — impact de la campagne \"2018 Promotion\"")
st.caption(
    "Pipeline : ingestion CSV -> Postgres (raw) -> Spark silver (nettoyage) -> "
    "Spark gold (agrégation) -> ce dashboard."
)

tab1, tab2, tab3, tab4 = st.tabs(
    [
        "1. Inscriptions (brutes / nettes)",
        "2. Profils démographiques",
        "3. Vols durant l'été",
        "Qualité des données",
    ]
)

# ---------------------------------------------------------------------------
# Insight 1
# ---------------------------------------------------------------------------
with tab1:
    st.subheader("Impact de la campagne sur les inscriptions")

    gross_year_type = load("enrollment_gross_by_year_type")
    fig1 = px.bar(
        gross_year_type,
        x="year",
        y="gross_enrollments",
        color="enrollment_type",
        barmode="group",
        title="Inscriptions brutes par an et par type d'inscription",
        labels={"gross_enrollments": "Inscriptions brutes", "year": "Année"},
    )
    st.plotly_chart(fig1, use_container_width=True)

    net_month = load("enrollment_gross_net_by_month").sort_values(["year", "month"])
    net_month["period"] = (
        net_month["year"].astype(int).astype(str) + "-" + net_month["month"].astype(int).astype(str).str.zfill(2)
    )
    col1, col2 = st.columns(2)
    with col1:
        fig2 = px.bar(
            net_month,
            x="period",
            y="net_new_members",
            title="Nouveaux membres nets par mois (brut - résiliations)",
            labels={"net_new_members": "Nouveaux membres nets", "period": "Mois"},
        )
        st.plotly_chart(fig2, use_container_width=True)
    with col2:
        fig3 = px.line(
            net_month,
            x="period",
            y="cumulative_net_members",
            title="Taille cumulée du portefeuille (net)",
            labels={"cumulative_net_members": "Membres nets cumulés", "period": "Mois"},
        )
        st.plotly_chart(fig3, use_container_width=True)

    st.markdown("**Rétention des membres inscrits en 2018, par type d'inscription**")
    churn = load("enrollment_2018_churn_by_type")
    churn_display = churn.copy()
    churn_display["churn_rate"] = (churn_display["churn_rate"] * 100).round(1).astype(str) + " %"
    st.dataframe(churn_display, use_container_width=True, hide_index=True)
    st.caption(
        "churn_rate = part des membres inscrits en 2018 ayant résilié depuis. "
        "Permet de comparer la qualité des inscriptions issues de la campagne vs standard."
    )

# ---------------------------------------------------------------------------
# Insight 2
# ---------------------------------------------------------------------------
with tab2:
    st.subheader("Quels profils ont le plus adopté la campagne ?")
    st.caption(
        "promotion_lift > 1 : ce profil est sur-représenté parmi les inscrits \"2018 Promotion\" "
        "par rapport aux inscrits \"Standard\" de la même année."
    )

    demo = load("demographic_adoption_2018")
    dims = sorted(demo["dimension"].unique())
    selected_dim = st.selectbox("Dimension démographique", dims)

    subset = demo[demo["dimension"] == selected_dim].sort_values("promotion_lift", ascending=False)
    fig4 = px.bar(
        subset,
        x="value",
        y="promotion_lift",
        title=f"Sur-représentation dans la campagne par {selected_dim}",
        labels={"promotion_lift": "Lift (promo vs standard)", "value": selected_dim},
    )
    fig4.add_hline(y=1, line_dash="dash", annotation_text="Pas de sur/sous-représentation")
    st.plotly_chart(fig4, use_container_width=True)

    st.dataframe(
        subset[["value", "standard_members", "promotion_members", "standard_share", "promotion_share", "promotion_lift"]],
        use_container_width=True,
        hide_index=True,
    )

# ---------------------------------------------------------------------------
# Insight 3
# ---------------------------------------------------------------------------
with tab3:
    st.subheader("Impact de la campagne sur les vols réservés en été (juin - août)")

    summer_overall = load("summer_flights_by_year_overall").sort_values("year")
    fig5 = px.line(
        summer_overall,
        x="year",
        y="summer_total_flights",
        markers=True,
        title="Total des vols réservés en été, par année",
        labels={"summer_total_flights": "Vols réservés (été)", "year": "Année"},
    )
    fig5.add_vline(x=2018, line_dash="dash", annotation_text="Campagne 2018")
    st.plotly_chart(fig5, use_container_width=True)

    summer_type = load("summer_flights_by_year_type").sort_values(["year", "enrollment_type"])
    fig6 = px.bar(
        summer_type,
        x="year",
        y="avg_flights_per_member",
        color="enrollment_type",
        barmode="group",
        title="Vols moyens par membre en été, par type d'inscription",
        labels={"avg_flights_per_member": "Vols moyens / membre", "year": "Année"},
    )
    st.plotly_chart(fig6, use_container_width=True)

    st.dataframe(summer_type, use_container_width=True, hide_index=True)

# ---------------------------------------------------------------------------
# Qualité des données (couche silver)
# ---------------------------------------------------------------------------
with tab4:
    st.subheader("Rapport de nettoyage des données (raw -> silver)")
    st.caption(
        "Chaque ligne correspond à une règle de nettoyage appliquée par le job Spark "
        "silver_job.py, et au nombre de lignes concernées."
    )

    dq = load("data_quality_report")
    tables_available = sorted(dq["table_source"].unique())
    selected_table = st.selectbox("Table source", tables_available)

    subset_dq = dq[dq["table_source"] == selected_table]
    st.dataframe(
        subset_dq[["regle_de_nettoyage", "valeur"]],
        use_container_width=True,
        hide_index=True,
    )

    raw_rows = subset_dq[subset_dq["regle_de_nettoyage"] == "lignes brutes"]["valeur"].sum()
    final_rows = subset_dq[subset_dq["regle_de_nettoyage"] == "lignes silver finales"]["valeur"].sum()
    col1, col2, col3 = st.columns(3)
    col1.metric("Lignes brutes", f"{raw_rows:,}".replace(",", " "))
    col2.metric("Lignes silver", f"{final_rows:,}".replace(",", " "))
    col3.metric("Lignes écartées/corrigées", f"{raw_rows - final_rows:,}".replace(",", " "))
