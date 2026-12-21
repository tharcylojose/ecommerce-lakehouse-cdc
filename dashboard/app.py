"""Dashboard Executivo, Auditoria SCD Tipo 2 e Observabilidade DataOps (Streamlit + Plotly)."""
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from queries import (
    create_duckdb_s3_connection,
    create_s3_client,
    fetch_airflow_audit_runs,
    fetch_catalog_with_reviews,
    fetch_category_performance,
    fetch_executive_kpis,
    fetch_omnichannel_funnel,
    fetch_scd2_customers_history,
    fetch_scd2_products_history,
    fetch_utm_attribution,
    inspect_s3_and_quarantine,
)

st.set_page_config(
    page_title="E-commerce Lakehouse & CDC Analytics",
    page_icon="🏛️",
    layout="wide",
)

st.title("🏛️ E-commerce Unified Lakehouse & CDC Platform")
st.caption(
    "Leitura Colunar Lock-Free via **DuckDB (`httpfs`)** direto de **Gold (`s3://gold`)**, "
    "unificando **PostgreSQL 16** + **MongoDB 7 (`rs0`)** + **dbt SCD Tipo 2** + **Airflow 2.10**."
)

if st.sidebar.button("🔄 Atualizar Dados do Lakehouse", use_container_width=True):
    st.cache_data.clear()

st.sidebar.markdown("### Stack Conectada")
st.sidebar.markdown(
    "- **OLTP:** FastAPI + PG16 + Mongo 7\n"
    "- **CDC:** Debezium 2.7 + Kafka KRaft\n"
    "- **Quality Gate:** Pandera + DLQ\n"
    "- **Storage:** MinIO S3 (Parquet Snappy)\n"
    "- **Warehouse:** dbt + DuckDB\n"
    "- **Orquestração:** Airflow 2.10"
)


@st.cache_data(ttl=20)
def load_dashboard_bundle() -> dict:
    con = create_duckdb_s3_connection()
    s3 = create_s3_client()
    try:
        kpis = fetch_executive_kpis(con)
        cat_df = fetch_category_performance(con)
        funnel_df = fetch_omnichannel_funnel(con)
        utm_df = fetch_utm_attribution(con)
        catalog_df = fetch_catalog_with_reviews(con)
        scd2_prod_df = fetch_scd2_products_history(con)
        scd2_cli_df = fetch_scd2_customers_history(con)
        try:
            audit_df = fetch_airflow_audit_runs(con)
        except Exception:
            audit_df = None
        buckets_df, rules_df, anomalies = inspect_s3_and_quarantine(s3)
        return {
            "kpis": kpis,
            "cat_df": cat_df,
            "funnel_df": funnel_df,
            "utm_df": utm_df,
            "catalog_df": catalog_df,
            "scd2_prod_df": scd2_prod_df,
            "scd2_cli_df": scd2_cli_df,
            "audit_df": audit_df,
            "buckets_df": buckets_df,
            "rules_df": rules_df,
            "anomalies": anomalies,
        }
    finally:
        con.close()


try:
    data = load_dashboard_bundle()
except Exception as exc:
    st.error(
        f"Não foi possível consultar os Parquets da camada Gold no MinIO S3: {exc}\n\n"
        "Verifique se a stack está ativa (`./tasks.ps1 up-full` ou `./tasks.ps1 dbt-build`)."
    )
    st.stop()

kpis = data["kpis"]
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Receita Faturada (SQL)", f"R$ {kpis['receita_brl']:,.2f}")
c2.metric("Lucro Bruto Estimado", f"R$ {kpis['lucro_brl']:,.2f}")
c3.metric("Pedidos Válidos", f"{kpis['pedidos_validos']:,}")
c4.metric("Ticket Médio", f"R$ {kpis['ticket_medio_brl']:,.2f}")
c5.metric(
    "Conversão Omnichannel",
    f"{kpis['taxa_conversao_pct']:.2f}%",
    help=f"Baseado em {kpis['total_sessoes']:,} sessões do MongoDB cruzadas com pedidos SQL",
)

st.divider()

tab_exec, tab_scd2, tab_ops = st.tabs(
    [
        "📊 Visão Executiva & Funil Poliglota",
        "⏳ Auditoria Temporal SCD Tipo 2 (dbt)",
        "🛡️ DataOps, Airflow & Quarentena DLQ",
    ]
)

with tab_exec:
    col_left, col_right = st.columns(2)

    with col_left:
        st.subheader("Funil Omnichannel (MongoDB Clickstream → PostgreSQL)")
        funnel_df = data["funnel_df"]
        fig_funnel = go.Figure(
            go.Funnel(
                y=funnel_df["etapa"],
                x=funnel_df["sessoes"],
                textinfo="value+percent initial",
            )
        )
        fig_funnel.update_layout(height=380, margin={"l": 10, "r": 10, "t": 20, "b": 10})
        st.plotly_chart(fig_funnel, use_container_width=True)

    with col_right:
        st.subheader("Receita Bruta vs. Lucro por Categoria")
        cat_df = data["cat_df"]
        fig_cat = px.bar(
            cat_df,
            x="categoria",
            y=["receita_brl", "lucro_bruto_brl"],
            barmode="group",
            labels={"value": "Valor (R$)", "categoria": "Categoria", "variable": "Métrica"},
        )
        fig_cat.update_layout(height=380, margin={"l": 10, "r": 10, "t": 20, "b": 10})
        st.plotly_chart(fig_cat, use_container_width=True)

    col_utm, col_cat_tbl = st.columns(2)
    with col_utm:
        st.subheader("Atribuição por Canal (`utm_source`) e Dispositivo")
        st.dataframe(data["utm_df"], use_container_width=True, hide_index=True)

    with col_cat_tbl:
        st.subheader("Catálogo SQL Enriquecido com Reviews do MongoDB")
        st.dataframe(data["catalog_df"], use_container_width=True, hide_index=True)

with tab_scd2:
    st.markdown(
        "Rastreamento histórico gerado pelos **`dbt snapshots`** (`snp_produtos_scd2` e "
        "`snp_clientes_scd2`). Quando um preço ou endereço muda no OLTP, a versão antiga é "
        "fechada (`valid_to` preenchido) e uma nova chave substituta (`_sk`) entra em vigor."
    )
    apenas_alterados = st.checkbox(
        "Mostrar apenas registros que já sofreram mutações históricas (>= 2 versões)",
        value=False,
    )

    st.subheader("Histórico SCD Tipo 2 — Catálogo de Produtos (`dim_produtos`)")
    df_p = data["scd2_prod_df"]
    if apenas_alterados:
        df_p = df_p[df_p["total_versoes_produto"] >= 2]
    st.dataframe(df_p, use_container_width=True, hide_index=True)

    st.subheader("Histórico SCD Tipo 2 — Clientes (`dim_clientes`)")
    df_c = data["scd2_cli_df"]
    if apenas_alterados:
        df_c = df_c[df_c["total_versoes_cliente"] >= 2]
    st.dataframe(df_c, use_container_width=True, hide_index=True)

with tab_ops:
    col_b, col_r = st.columns(2)
    with col_b:
        st.subheader("Armazenamento S3 por Camada Medallion (MinIO)")
        st.dataframe(data["buckets_df"], use_container_width=True, hide_index=True)

    with col_r:
        st.subheader("Anomalias Bloqueadas pelo Pandera Gate (Amostra Quarentena)")
        rules_df = data["rules_df"]
        if not rules_df.empty:
            fig_rules = px.bar(
                rules_df,
                x="ocorrencias_amostra",
                y="regra_violada",
                orientation="h",
                labels={"ocorrencias_amostra": "Ocorrências", "regra_violada": "Regra Pandera"},
            )
            fig_rules.update_layout(height=280, margin={"l": 10, "r": 10, "t": 10, "b": 10})
            st.plotly_chart(fig_rules, use_container_width=True)
        else:
            st.info("Nenhuma anomalia encontrada na amostra atual da quarentena.")

    st.subheader("Histórico Auditado de Execuções da DAG (`Apache Airflow 2.10`)")
    if data["audit_df"] is not None and not data["audit_df"].empty:
        st.dataframe(data["audit_df"], use_container_width=True, hide_index=True)
    else:
        st.info("Aguardando a primeira gravação de auditoria da DAG em `s3://gold/pipeline_audit_runs`.")

    st.subheader("Inspetor Forense da Dead Letter Queue (`s3://quarantine`)")
    if data["anomalies"]:
        st.json(data["anomalies"][:3])
