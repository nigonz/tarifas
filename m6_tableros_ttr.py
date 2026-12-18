import io
import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st
from m5_historico_ingesta import cargar_historico

fmt_int = lambda x: f"{x:,.0f}".replace(",", ".")
fmt_ars = lambda x: f"$ {x:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
fmt_millones = lambda x: f"$ {x / 1e6:,.1f} M".replace(",", "X").replace(".", ",").replace("X", ".")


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


def _resaltar_diferencias(df_comp: pd.DataFrame, cols_diff: list):
    def _color(val):
        if pd.isna(val):
            return ""
        if abs(val) > 0.01:
            return "background-color: #7f1d1d; color: #fecaca; font-weight: bold;"
        return ""
    return df_comp.style.map(_color, subset=cols_diff).format(precision=2, thousands=".", decimal=",")


def _formatear_tabla(df: pd.DataFrame, cols_int: list = (), cols_ars: list = ()):
    if df.size <= pd.get_option("styler.render.max_elements"):
        return df.style.format(fmt_int, subset=list(cols_int), na_rep="").format(fmt_ars, subset=list(cols_ars), na_rep="")
    out = df.copy()
    for cols, fmt in ((cols_int, fmt_int), (cols_ars, fmt_ars)):
        for c in cols:
            out[c] = out[c].map(lambda v: "" if pd.isna(v) else fmt(v))
    return out


def render():
    st.subheader("6. Tableros Históricos TTR (Recaudación, Tarifas y Cuadros de Usos)")

    df_all = cargar_historico()
    if df_all.empty:
        st.info("ℹ️ Todavía no hay datos en el histórico. Cargá al menos un mes en el **Módulo 5**.")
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
        st.caption(f"Histórico disponible: **{len(periodos)}** período(s) | Total registros: **{fmt_int(len(df_all))}**")

    df_cur = df_all[df_all["periodo"] == periodo_sel].copy()
    df_prev = df_all[df_all["periodo"] == periodo_comp].copy() if periodo_comp != "(Ninguno)" else pd.DataFrame()

    # KPIs principales con variación MoM / vs período comparado
    usos_c = df_cur["USOS"].sum()
    rec_c = df_cur["Recaudacion_TRSUBE"].sum()
    rec_nl_c = df_cur["Recaudacion_TRSUBE_NL"].sum()
    dif_c = rec_c - rec_nl_c

    d_usos = d_rec = d_rec_nl = None
    if not df_prev.empty:
        usos_p = df_prev["USOS"].sum()
        rec_p = df_prev["Recaudacion_TRSUBE"].sum()
        rec_nl_p = df_prev["Recaudacion_TRSUBE_NL"].sum()
        d_usos = f"{((usos_c - usos_p) / usos_p * 100):+.2f}% vs {periodo_comp}" if usos_p else None
        d_rec = f"{((rec_c - rec_p) / rec_p * 100):+.2f}% vs {periodo_comp}" if rec_p else None
        d_rec_nl = f"{((rec_nl_c - rec_nl_p) / rec_nl_p * 100):+.2f}% vs {periodo_comp}" if rec_nl_p else None

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Usos Totales", fmt_int(usos_c), delta=d_usos)
    k2.metric("Recaudación TRSUBE", fmt_ars(rec_c), delta=d_rec)
    k3.metric("Recaudación TRSUBE_NL", fmt_ars(rec_nl_c), delta=d_rec_nl)
    k4.metric("Dif. TRSUBE - NL", fmt_ars(dif_c))

    tab1, tab2, tab3, tab4 = st.tabs([
        "💰 Tablero 1: Recaudación",
        "🏷️ Tablero 2: Tarifas (Vistas A–F)",
        "📊 Tablero 3: Cuadros de Usos",
        "📈 Evolución Histórica",
    ])

    # ---------------------------------------------------------
    # TABLERO 1: RECAUDACIÓN
    # ---------------------------------------------------------
    with tab1:
        st.markdown(f"#### Recaudación TTR — `{periodo_sel}`")
        cf1, cf2, cf3, cf4, cf5, cf6 = st.columns(6)
        with cf1:
            secs_sel = st.multiselect("final_seccion", sorted(df_cur["final_seccion"].unique()), default=[], key="t1_sec")
        with cf2:
            pases_sel = st.selectbox("PASES", ["Todos", 0, 1], index=0, key="t1_pases")
        with cf3:
            f1_sel = st.selectbox("FILTRO_1", ["Todos", 0, 1], index=0, key="t1_f1")
        with cf4:
            ramal_sel = st.multiselect("RAMAL", sorted(df_cur["RAMAL"].unique()), default=[], key="t1_ramal")
        with cf5:
            linea_sel = st.multiselect("Línea", sorted(df_cur["LINEA_SILAS_DNGFF"].unique()), default=[], key="t1_linea")
        concat_sel = []
        tiene_concat = "CONCAT_MACHEO2" in df_cur.columns and (df_cur["CONCAT_MACHEO2"].fillna("").astype(str) != "").any()
        with cf6:
            if tiene_concat:
                concat_sel = st.multiselect("CONCAT_MACHEO2", sorted(df_cur["CONCAT_MACHEO2"].astype(str).unique()), default=[], key="t1_concat")
            else:
                st.caption("CONCAT_MACHEO2 no disponible: volvé a guardar el período en el Módulo 5.")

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
            df_t1 = df_t1[df_t1["LINEA_SILAS_DNGFF"].isin(linea_sel)]
        if concat_sel:
            df_t1 = df_t1[df_t1["CONCAT_MACHEO2"].astype(str).isin(concat_sel)]

        res_grupo = df_t1.groupby("GRUPO_TARIFARIO", as_index=False).agg(
            Usos=("USOS", "sum"),
            Recaudacion_TRSUBE=("Recaudacion_TRSUBE", "sum"),
        )

        st.markdown("**Subtotales por Grupo Tarifario**")
        st.dataframe(_formatear_tabla(res_grupo, ["Usos"], ["Recaudacion_TRSUBE"]), width="stretch", hide_index=True)

        res_linea = df_t1.groupby(["GRUPO_TARIFARIO", "LINEA_SILAS_DNGFF"], as_index=False).agg(
            Usos=("USOS", "sum"),
            Recaudacion_TRSUBE=("Recaudacion_TRSUBE", "sum"),
        )
        res_linea = res_linea.sort_values(["GRUPO_TARIFARIO", "LINEA_SILAS_DNGFF"])

        st.markdown("**Detalle por Grupo y Línea**")
        st.dataframe(_formatear_tabla(res_linea, ["Usos"], ["Recaudacion_TRSUBE"]), width="stretch", hide_index=True)
        _exportar_excel(res_linea, f"recaudacion_ttr_{periodo_sel}.xlsx")

    # ---------------------------------------------------------
    # TABLERO 2: TARIFAS (VISTAS A - F)
    # ---------------------------------------------------------
    with tab2:
        st.markdown(f"#### Tarifas Promedio Simple por Registro — `{periodo_sel}`")
        if not df_prev.empty:
            st.caption(f"Semáforo activo comparando contra `{periodo_comp}` (se resaltan diferencias > $0,01).")

        vistas = [
            ("Vista A — Energía 3 (GO) | SGI, SGIKM | FH | Sec. 0 incluida", 3, "grupo", ["SGI", "SGIKM"], "TARIFA BASE ITG TRSUBE_FINAL", True),
            ("Vista B — Energía 1 (GNC) | SGI, SGIKM | FH | Sec. 0 excluida", 1, "grupo", ["SGI", "SGIKM"], "TARIFA BASE ITG TRSUBE_FINAL", False),
            ("Vista C — Energía 2 (Eléctrico) | Todos | FH | Sec. 0 excluida", 2, "grupo", sorted(df_cur["GRUPO_TARIFARIO"].unique().tolist()), "TARIFA BASE ITG TRSUBE_FINAL", False),
            ("Vista D — Energía 3 (GO) | SGII (líneas dinámicas) | FI", 3, "linea", ["SGII"], "TARIFA BASE ITG TRSUBE_FINAL_NL", True),
            ("Vista E — Energía 2 (Eléctrico) | SGII (líneas dinámicas) | FI", 2, "linea", ["SGII"], "TARIFA BASE ITG TRSUBE_FINAL_NL", True),
            ("Vista F — Energía 1 (GNC) | SGII (líneas dinámicas) | FI", 1, "linea", ["SGII"], "TARIFA BASE ITG TRSUBE_FINAL_NL", True),
        ]

        for titulo, ener, modo, grps, col_val, inc0 in vistas:
            with st.expander(titulo, expanded=titulo.startswith("Vista A")):
                piv_c = _construir_vista_tarifas(df_cur, ener, modo, grps, col_val, inc0)
                if piv_c.empty:
                    st.info("Sin registros para esta combinación en el período seleccionado.")
                    continue
                piv_c_fmt = _formatear_tabla(piv_c, cols_ars=[c for c in piv_c.columns if c not in ["compilado_ts", "final_seccion"]])

                if not df_prev.empty:
                    piv_p = _construir_vista_tarifas(df_prev, ener, modo, grps, col_val, inc0)
                    if not piv_p.empty:
                        merged = piv_c.merge(piv_p, on=["compilado_ts", "final_seccion"], how="left", suffixes=("", "_ant"))
                        cols_val = [c for c in piv_c.columns if c not in ["compilado_ts", "final_seccion"]]
                        cols_diff = []
                        for c in cols_val:
                            c_ant = f"{c}_ant"
                            if c_ant in merged.columns:
                                c_dif = f"Δ_{c}"
                                merged[c_dif] = (merged[c] - merged[c_ant]).round(2)
                                cols_diff.append(c_dif)
                        st.dataframe(_resaltar_diferencias(merged, cols_diff), width="stretch", hide_index=True)
                    else:
                        st.dataframe(piv_c_fmt, width="stretch", hide_index=True)
                else:
                    st.dataframe(piv_c_fmt, width="stretch", hide_index=True)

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
            cols_secciones = [c for c in piv_u.columns if c not in ["GRUPO_TARIFARIO", "sin_nominalizar", "compilado_ts", "LINEA_SILAS_DNGFF", "TARIFA"]]
            st.dataframe(_formatear_tabla(piv_u, cols_secciones, ["TARIFA"]), width="stretch", hide_index=True)
            _exportar_excel(piv_u, f"cuadros_usos_{periodo_sel}.xlsx")

    # ---------------------------------------------------------
    # EVOLUCIÓN HISTÓRICA
    # ---------------------------------------------------------
    with tab4:
        st.markdown("#### 📈 Evolución Mensual por Grupo Tarifario")
        evo = (
            df_all.groupby(["periodo", "GRUPO_TARIFARIO"], as_index=False)
            .agg(
                Usos=("USOS", "sum"),
                Recaudacion_TRSUBE=("Recaudacion_TRSUBE", "sum"),
                Tarifa_Promedio=("TARIFA BASE ITG TRSUBE_FINAL", "mean"),
            )
            .sort_values("periodo")
        )

        g1, g2 = st.columns(2)
        with g1:
            fig_rec = px.bar(
                evo, x="periodo", y="Recaudacion_TRSUBE", color="GRUPO_TARIFARIO",
                title="Recaudación TRSUBE por Período", barmode="stack",
                color_discrete_sequence=["#0F4C5C", "#209180", "#E36414"],
            )
            st.plotly_chart(fig_rec, use_container_width=True)
        with g2:
            fig_usos = px.line(
                evo, x="periodo", y="Usos", color="GRUPO_TARIFARIO",
                markers=True, title="Evolución de Usos por Período",
                color_discrete_sequence=["#0F4C5C", "#209180", "#E36414"],
            )
            st.plotly_chart(fig_usos, use_container_width=True)
