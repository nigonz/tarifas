import io
import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st
from m5_historico_ingesta import cargar_historico

fmt_int = lambda x: f"{x:,.0f}".replace(",", ".")
fmt_ars = lambda x: f"$ {x:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def estilizar_tabla(df: pd.DataFrame):
    return (
        df.reset_index(drop=True)
        .style
        .set_properties(
            **{
                "background-color": "#232E30",
                "color": "#F7F4EA",
                "border-color": "#364648",
                "font-family": '"Cormorant Garamond", Georgia, serif',
                "font-variant-numeric": "tabular-nums",
            }
        )
        .apply(
            lambda row: [
                "background-color: #1D2628"
                if row.name % 2 == 1
                else "background-color: #232E30"
            ]
            * len(row),
            axis=1,
        )
        .set_table_styles(
            [
                {
                    "selector": "thead th",
                    "props": [
                        ("background-color", "#141B1C"),
                        ("color", "#C8B9A0"),
                        ("border-bottom", "2px solid #0E7C6B"),
                        ("font-weight", "700"),
                    ],
                }
            ]
        )
    )


def _styler_ttr(df: pd.DataFrame):
    """Aplica formato argentino manteniendo el ordenamiento numérico real."""
    fmt_map = {}
    if "Usos" in df.columns:
        fmt_map["Usos"] = fmt_int
    if "Recaudacion_TRSUBE" in df.columns:
        fmt_map["Recaudacion_TRSUBE"] = fmt_ars
    if "TARIFA" in df.columns:
        fmt_map["TARIFA"] = fmt_ars
    return estilizar_tabla(df).format(fmt_map)


def _exportar_excel(df: pd.DataFrame, nombre: str):
    buf = io.BytesIO()
    df.to_excel(buf, index=False, engine="openpyxl")
    st.download_button(
        label=f"⬇️ Exportar a Excel ({nombre})",
        data=buf.getvalue(),
        file_name=nombre,
        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )


def _construir_vista_tarifas(df_per: pd.DataFrame, energia: int, modo_col: str, grupos: list, col_valor: str, inc_sec0: bool):
    sub = df_per[(df_per["ENERGIA"] == energia) & (df_per["GRUPO_TARIFARIO"].isin(grupos))].copy()
    if not inc_sec0:
        sub = sub[sub["final_seccion"] != 0]
    if sub.empty:
        return pd.DataFrame()

    col_pivot = "GRUPO_TARIFARIO" if modo_col == "grupo" else "LINEA_SILAS_DNGFF"
    piv = sub.pivot_table(
        index=["compilado_ts", "final_seccion"],
        columns=col_pivot,
        values=col_valor,
        aggfunc="mean",
    )
    piv = piv.round(2).reset_index()
    piv.columns = [str(c) for c in piv.columns]
    return piv


def render():
    st.subheader("6. Tableros TTR (Recaudación, Tarifas y Cuadros de Usos)")

    df_all = cargar_historico()
    if df_all.empty:
        st.info("ℹ️ Todavía no hay datos cargados. Cargá al menos un mes en el **Módulo 5 (Base Matcheo TTR)**.")
        return

    periodos = sorted(df_all["periodo"].unique().tolist(), reverse=True)

    # Selectores globales tipo Power BI
    f1, f2, f3 = st.columns([1.2, 1.2, 2])
    with f1:
        periodo_sel = st.selectbox("📅 Período principal", periodos, index=0, key="m6_per_sel")
    with f2:
        opciones_comp = ["(Ninguno)"] + [p for p in periodos if p != periodo_sel]
        periodo_comp = st.selectbox("🔄 Comparar contra", opciones_comp, index=0 if len(opciones_comp) == 1 else 1, key="m6_per_comp")
    with f3:
        st.write("")
        st.write("")
        st.caption(f"Base disponible: **{len(periodos)}** período(s) | Total registros: **{fmt_int(len(df_all))}**")

    df_cur = df_all[df_all["periodo"] == periodo_sel].copy()
    df_prev = df_all[df_all["periodo"] == periodo_comp].copy() if periodo_comp != "(Ninguno)" else pd.DataFrame()

    # KPIs principales con variación MoM / vs período comparado
    usos_c = df_cur["USOS"].sum()
    rec_c = df_cur["Recaudacion_TRSUBE"].sum()

    d_usos = d_rec = None
    if not df_prev.empty:
        usos_p = df_prev["USOS"].sum()
        rec_p = df_prev["Recaudacion_TRSUBE"].sum()
        d_usos = f"{((usos_c - usos_p) / usos_p * 100):+.2f}% vs {periodo_comp}" if usos_p else None
        d_rec = f"{((rec_c - rec_p) / rec_p * 100):+.2f}% vs {periodo_comp}" if rec_p else None

    k1, k2 = st.columns(2)
    k1.metric("Usos Totales", fmt_int(usos_c), delta=d_usos)
    k2.metric("Recaudación TRSUBE", fmt_ars(rec_c), delta=d_rec)

    tab1, tab2, tab3, tab4 = st.tabs([
        "💰 Tablero 1: Recaudación",
        "🏷️ Tablero 2: Tarifas (Vistas A–F)",
        "📊 Tablero 3: Cuadros de Usos",
        "📈 Evolución",
    ])

    # ---------------------------------------------------------
    # TABLERO 1: RECAUDACIÓN
    # ---------------------------------------------------------
    with tab1:
        st.markdown(f"#### Recaudación TTR — `{periodo_sel}`")
        cf1, cf2, cf3, cf4 = st.columns(4)
        with cf1:
            secs_sel = st.multiselect("final_seccion", sorted(df_cur["final_seccion"].unique()), default=[], key="t1_sec")
        with cf2:
            pases_sel = st.selectbox("PASES", ["Todos", 0, 1], index=0, key="t1_pases")
        with cf3:
            f1_sel = st.selectbox("FILTRO_1", ["Todos", 0, 1], index=0, key="t1_f1")
        with cf4:
            ramal_sel = st.multiselect("RAMAL", sorted(df_cur["RAMAL"].unique()), default=[], key="t1_ramal")

        cf5, cf6 = st.columns(2)
        with cf5:
            lineas_disp = sorted(df_cur["LINEA_SILAS_DNGFF"].dropna().astype(str).unique())
            linea_sel = st.multiselect("LINEA_SILAS_DNGFF", lineas_disp, default=[], key="t1_linea")
        with cf6:
            if "CONCAT_MACHEO2" in df_cur.columns:
                concats_disp = sorted(df_cur["CONCAT_MACHEO2"].dropna().astype(str).unique())
                concat_sel = st.multiselect("CONCAT_MACHEO2", concats_disp, default=[], key="t1_concat")
            else:
                concat_sel = []
                st.caption("⚠️ Este período no tiene `CONCAT_MACHEO2`. Volvé a guardarlo en M5 (Base Matcheo TTR) para habilitar este filtro.")

        df_t1 = df_cur.copy()
        if secs_sel:
            df_t1 = df_t1[df_t1["final_seccion"].isin(secs_sel)]
        if pases_sel != "Todos":
            df_t1 = df_t1[df_t1["PASES"] == pases_sel]
        if f1_sel != "Todos":
            df_t1 = df_t1[df_t1["FILTRO_1"] == f1_sel]
        if ramal_sel:
            df_t1 = df_t1[df_t1["RAMAL"].isin(ramal_sel)]
        if linea_sel:
            df_t1 = df_t1[df_t1["LINEA_SILAS_DNGFF"].astype(str).isin(linea_sel)]
        if concat_sel and "CONCAT_MACHEO2" in df_t1.columns:
            df_t1 = df_t1[df_t1["CONCAT_MACHEO2"].astype(str).isin(concat_sel)]

        res_grupo = df_t1.groupby("GRUPO_TARIFARIO", as_index=False).agg(
            Usos=("USOS", "sum"),
            Recaudacion_TRSUBE=("Recaudacion_TRSUBE", "sum"),
        )

        st.markdown("**Subtotales por Grupo Tarifario**")
        st.dataframe(
            _styler_ttr(res_grupo),
            width="stretch",
            hide_index=True,
            alt="Usos y recaudación total agrupados por grupo tarifario.",
        )

        res_linea = (
            df_t1.groupby(["GRUPO_TARIFARIO", "LINEA_SILAS_DNGFF"], as_index=False)
            .agg(
                Usos=("USOS", "sum"),
                Recaudacion_TRSUBE=("Recaudacion_TRSUBE", "sum"),
            )
            .sort_values(["GRUPO_TARIFARIO", "LINEA_SILAS_DNGFF"])
        )

        st.markdown("**Detalle por Grupo y Línea**")
        st.dataframe(
            _styler_ttr(res_linea),
            width="stretch",
            hide_index=True,
            alt="Usos y recaudación detallados por grupo tarifario y línea.",
        )
        _exportar_excel(res_linea, f"recaudacion_ttr_{periodo_sel}.xlsx")

    # ---------------------------------------------------------
    # TABLERO 2: TARIFAS (VISTAS A - F)
    # ---------------------------------------------------------
    with tab2:
        st.markdown(f"#### Tarifas Promedio Simple por Registro — `{periodo_sel}`")

        vistas = [
            ("Tarifas Promedio — SGI y SGIKM (GO)", 3, "grupo", ["SGI", "SGIKM"], "TARIFA BASE ITG TRSUBE_FINAL", True),
            ("Tarifas Promedio — SGI y SGIKM (GNC)", 1, "grupo", ["SGI", "SGIKM"], "TARIFA BASE ITG TRSUBE_FINAL", False),
            ("Tarifas Promedio — Todos los grupos (Eléctrico)", 2, "grupo", sorted(df_cur["GRUPO_TARIFARIO"].unique().tolist()), "TARIFA BASE ITG TRSUBE_FINAL", False),
            ("Tarifas por Línea — SGII (GO)", 3, "linea", ["SGII"], "TARIFA BASE ITG TRSUBE_FINAL", True),
            ("Tarifas por Línea — SGII (Eléctrico)", 2, "linea", ["SGII"], "TARIFA BASE ITG TRSUBE_FINAL", True),
            ("Tarifas por Línea — SGII (GNC)", 1, "linea", ["SGII"], "TARIFA BASE ITG TRSUBE_FINAL", True),
        ]

        for idx, (titulo, ener, modo, grps, col_val, inc0) in enumerate(vistas):
            with st.expander(titulo, expanded=idx == 0):
                piv_c = _construir_vista_tarifas(df_cur, ener, modo, grps, col_val, inc0)
                if piv_c.empty:
                    st.info("Sin registros para esta combinación en el período seleccionado.")
                    continue

                piv_c = piv_c.rename(columns={
                    "compilado_ts": "Tipo Tarifa",
                    "final_seccion": "Sección",
                }).replace("None", "—")
                st.dataframe(
                    estilizar_tabla(piv_c).format(
                        precision=2,
                        thousands=".",
                        decimal=",",
                        na_rep="—",
                    ),
                    width="stretch",
                    hide_index=True,
                    alt=f"Tarifas del período {periodo_sel}: {titulo}.",
                )

    # ---------------------------------------------------------
    # TABLERO 3: CUADROS DE USOS
    # ---------------------------------------------------------
    with tab3:
        st.markdown(f"#### Cuadros de Usos (Secciones 1 a 9) — `{periodo_sel}`")
        u1, u2, u3 = st.columns([1.2, 1, 1])
        with u1:
            busq_linea = st.text_input("🔎 Buscar por línea (ej: 57, LP506)", value="", key="t3_busq").strip()
        with u2:
            solo_f1_0 = st.checkbox("FILTRO_1 = 0", value=True, key="t3_f1")
        with u3:
            solo_pases_0 = st.checkbox("PASES = 0", value=True, key="t3_pases")

        df_u = df_cur[df_cur["final_seccion"].between(1, 9)].copy()
        if solo_f1_0:
            df_u = df_u[df_u["FILTRO_1"] == 0]
        if solo_pases_0:
            df_u = df_u[df_u["PASES"] == 0]
        if busq_linea:
            df_u = df_u[df_u["LINEA_SILAS_DNGFF"].str.contains(busq_linea, case=False, na=False)]

        st.metric("Usos en Cuadro (según filtros)", fmt_int(df_u["USOS"].sum()))

        if df_u.empty:
            st.info("Sin datos para los filtros seleccionados.")
        else:
            piv_u = df_u.pivot_table(
                index=["GRUPO_TARIFARIO", "sin_nominalizar", "compilado_ts", "LINEA_SILAS_DNGFF", "TARIFA"],
                columns="final_seccion",
                values="USOS",
                aggfunc="sum",
                fill_value=0,
            ).reset_index()
            piv_u.columns = [str(c) for c in piv_u.columns]
            cols_sec = [c for c in piv_u.columns if c.isdigit()]
            fmt_u = {c: fmt_int for c in cols_sec}
            if "TARIFA" in piv_u.columns:
                fmt_u["TARIFA"] = fmt_ars
            st.dataframe(
                estilizar_tabla(piv_u).format(fmt_u),
                width="stretch",
                hide_index=True,
                alt="Usos por grupo tarifario, línea y sección para el período seleccionado.",
            )
            _exportar_excel(piv_u, f"cuadros_usos_{periodo_sel}.xlsx")

    # ---------------------------------------------------------
    # EVOLUCIÓN
    # ---------------------------------------------------------
    with tab4:
        st.markdown("#### 📈 Evolución")
        evo = (
            df_all.groupby(["periodo", "GRUPO_TARIFARIO"], as_index=False)
            .agg(
                Usos=("USOS", "sum"),
                Recaudación=("Recaudacion_TRSUBE", "sum"),
            )
            .sort_values("periodo")
            .rename(columns={
                "periodo": "Período",
                "GRUPO_TARIFARIO": "Grupo Tarifario",
            })
        )
        periodos_evo = sorted(evo["Período"].astype(str).unique().tolist())
        orden_grupos = ["SGI", "SGIKM", "SGII"]
        colores_grupos = {
            "SGI": "#056C5C",
            "SGIKM": "#E36414",
            "SGII": "#CCBCA1",
        }
        orden_categorias = {
            "Período": periodos_evo,
            "Grupo Tarifario": orden_grupos,
        }

        if len(periodos_evo) == 1:
            st.caption("La evolución temporal se completará a medida que se incorporen más períodos al histórico.")

        grupo_usos = st.selectbox(
            "Grupo Tarifario — Usos",
            ["Todos", *orden_grupos],
            key="m6_evo_grupo_usos",
        )
        evo_usos = evo if grupo_usos == "Todos" else evo[evo["Grupo Tarifario"] == grupo_usos]

        fig_usos = px.bar(
            evo_usos,
            x="Período",
            y="Usos",
            color="Grupo Tarifario",
            barmode="group",
            title="Cantidad de Usos por Grupo Tarifario",
            color_discrete_map=colores_grupos,
            category_orders=orden_categorias,
            labels={"Período": "Período", "Usos": "Usos", "Grupo Tarifario": "Grupo Tarifario"},
        )
        fig_usos.update_xaxes(type="category", categoryorder="array", categoryarray=periodos_evo)
        fig_usos.update_yaxes(title_text="Usos", tickformat=",.0f")
        fig_usos.update_layout(
            legend_title_text="Grupo Tarifario",
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
        )
        st.plotly_chart(
            fig_usos,
            width="stretch",
            alt="Cantidad de usos por período y grupo tarifario.",
        )

        fig_rec = px.bar(
            evo,
            x="Período",
            y="Recaudación",
            color="Grupo Tarifario",
            barmode="stack",
            title="Recaudación TRSUBE por Grupo Tarifario",
            color_discrete_map=colores_grupos,
            category_orders=orden_categorias,
            labels={
                "Período": "Período",
                "Recaudación": "Recaudación ($)",
                "Grupo Tarifario": "Grupo Tarifario",
            },
        )
        fig_rec.update_xaxes(type="category", categoryorder="array", categoryarray=periodos_evo)
        fig_rec.update_yaxes(title_text="Recaudación ($)", tickprefix="$ ", tickformat=",.0f")
        fig_rec.update_layout(
            legend_title_text="Grupo Tarifario",
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
        )
        st.plotly_chart(
            fig_rec,
            width="stretch",
            alt="Recaudación TRSUBE por período y grupo tarifario.",
        )

        st.markdown(f"##### Cantidad de Usos por Sección y Grupo Tarifario — `{periodo_sel}`")
        df_seccion = (
            df_cur.groupby(["final_seccion", "GRUPO_TARIFARIO"], as_index=False)
            .agg(Usos=("USOS", "sum"))
        )
        df_seccion["Sección"] = pd.to_numeric(df_seccion["final_seccion"], errors="coerce")
        df_seccion = df_seccion.dropna(subset=["Sección"]).copy()
        df_seccion["Sección"] = df_seccion["Sección"].astype(int).astype(str)
        df_seccion.rename(columns={"GRUPO_TARIFARIO": "Grupo Tarifario"}, inplace=True)
        orden_secciones = sorted(df_seccion["Sección"].unique().tolist(), key=int)

        fig_seccion = px.bar(
            df_seccion,
            x="Sección",
            y="Usos",
            color="Grupo Tarifario",
            barmode="group",
            title="Cantidad de Usos por Sección",
            color_discrete_map=colores_grupos,
            category_orders={"Sección": orden_secciones, "Grupo Tarifario": orden_grupos},
            labels={
                "Sección": "Sección",
                "Usos": "Usos",
                "Grupo Tarifario": "Grupo Tarifario",
            },
        )
        fig_seccion.update_xaxes(type="category", categoryorder="array", categoryarray=orden_secciones)
        fig_seccion.update_yaxes(title_text="Usos", tickformat=",.0f")
        fig_seccion.update_layout(
            legend_title_text="Grupo Tarifario",
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
        )
        st.plotly_chart(
            fig_seccion,
            width="stretch",
            alt=f"Cantidad de usos por sección y grupo tarifario para {periodo_sel}.",
        )