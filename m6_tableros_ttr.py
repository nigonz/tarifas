import io
import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from m5_historico_ingesta import cargar_historico

fmt_int = lambda x: f"{x:,.0f}".replace(",", ".")
fmt_ars = lambda x: f"$ {x:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")

COLORES_GT = {
    "SGI": "#0E7C6B",
    "SGIKM": "#E36414",
    "SGII": "#C8B9A0",
}
ORDEN_GRUPOS = ["SGI", "SGIKM", "SGII"]


def _formatear_compacto(valor: float, es_plata: bool = False) -> str:
    """Formato corto y legible para etiquetas sobre barras."""
    prefijo = "$ " if es_plata else ""
    if abs(valor) >= 1e9:
        return f"{prefijo}{valor / 1e9:,.1f} B".replace(",", "X").replace(".", ",").replace("X", ".")
    if abs(valor) >= 1e6:
        return f"{prefijo}{valor / 1e6:,.1f} M".replace(",", "X").replace(".", ",").replace("X", ".")
    if abs(valor) >= 1e3:
        return f"{prefijo}{valor / 1e3:,.0f} mil".replace(",", ".")
    return f"{prefijo}{valor:,.0f}".replace(",", ".")


def _aplicar_estilo_barras(fig: go.Figure, es_plata: bool = False) -> go.Figure:
    """Leyenda horizontal arriba (sin recortes) y estética oscura consistente."""
    fig.update_layout(
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#F7F4EA", family="Spectral, Georgia, serif"),
        legend=dict(
            title_text="",
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="center",
            x=0.5,
        ),
        margin=dict(t=70, b=40, l=20, r=20),
    )
    if es_plata:
        fig.update_yaxes(tickprefix="$ ")
    return fig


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
            ] * len(row),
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


import io
import math
import pandas as pd
import xlsxwriter


def _exportar_excel(df: pd.DataFrame, sheet_name: str = "Datos") -> bytes:
    """Exporta un DataFrame a Excel (.xlsx) usando xlsxwriter con constant_memory=True,
    escribiendo celda por celda para evitar el bug de columnas en blanco."""
    buf = io.BytesIO()
    workbook = xlsxwriter.Workbook(
        buf,
        {"in_memory": True, "constant_memory": True, "nan_inf_to_errors": True},
    )
    worksheet = workbook.add_worksheet(sheet_name[:31])

    # Encabezados
    cols = [str(c) for c in df.columns]
    for col_idx, col_name in enumerate(cols):
        worksheet.write(0, col_idx, col_name)

    # Filas celda por celda (compatible con constant_memory=True)
    for row_idx, row in enumerate(df.itertuples(index=False, name=None), start=1):
        for col_idx, val in enumerate(row):
            if val is None or pd.isna(val):
                worksheet.write_blank(row_idx, col_idx, None)
            elif isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
                worksheet.write_blank(row_idx, col_idx, None)
            else:
                worksheet.write(row_idx, col_idx, val)

    workbook.close()
    return buf.getvalue()


def _construir_vista_tarifas(
    df_per: pd.DataFrame,
    energia: int,
    modo_col: str,
    grupos: list,
    col_valor: str,
    inc_sec0: bool,
) -> pd.DataFrame:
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


def render_grilla_donas_seccion(
    df_periodo: pd.DataFrame,
    col_seccion: str = "final_seccion",
    col_gt: str = "GRUPO_TARIFARIO",
    col_usos: str = "USOS",
    periodo_label: str = "",
):
    """
    Grilla de tortitas (donas): 1 por cada sección con usos > 0.
    - Se muestran de a 2 columnas (ej: 1-2, 3-4, 5-6, 7-8).
    - Si la cantidad es impar (ej: Sección 9), la última ocupa todo el ancho sola.
    """
    df = df_periodo.copy()
    df[col_usos] = pd.to_numeric(df[col_usos], errors="coerce").fillna(0)
    df[col_gt] = df[col_gt].astype(str).str.strip()
    df[col_seccion] = pd.to_numeric(df[col_seccion], errors="coerce")
    df = df.dropna(subset=[col_seccion]).copy()
    df[col_seccion] = df[col_seccion].astype(int).astype(str)

    agg = df.groupby([col_seccion, col_gt], as_index=False)[col_usos].sum()
    total_general = float(agg[col_usos].sum())
    if total_general <= 0:
        st.info("No hay usos para graficar en el período seleccionado.")
        return

    tot_por_sec = (
        agg.groupby(col_seccion, as_index=False)[col_usos]
        .sum()
        .rename(columns={col_usos: "usos_sec"})
    )
    tot_por_sec = tot_por_sec[tot_por_sec["usos_sec"] > 0].copy()
    tot_por_sec["_ord"] = pd.to_numeric(tot_por_sec[col_seccion], errors="coerce")
    tot_por_sec = tot_por_sec.sort_values(by=["_ord", col_seccion]).drop(columns=["_ord"])

    st.markdown(f"##### Composición de Usos por Sección y GT — `{periodo_label}`")
    st.caption(
        "Cada tortita muestra la proporción de **SGI / SGIKM / SGII** dentro de esa sección; "
        "el centro indica qué **% del Total General** concentra la sección."
    )

    def _crear_fig_dona(sec: str) -> go.Figure:
        sub = agg[(agg[col_seccion] == sec) & (agg[col_usos] > 0)].copy()
        usos_sec = float(sub[col_usos].sum())
        pct_total_sec = (usos_sec / total_general) * 100.0
        sub["pct_sobre_total"] = (sub[col_usos] / total_general) * 100.0
        sub["pct_en_seccion"] = (sub[col_usos] / usos_sec) * 100.0

        fig = go.Figure(
            data=[
                go.Pie(
                    labels=sub[col_gt],
                    values=sub[col_usos],
                    hole=0.58,
                    marker=dict(
                        colors=[COLORES_GT.get(g, "#6C8082") for g in sub[col_gt]]
                    ),
                    textinfo="percent",
                    textposition="inside",
                    customdata=sub[["pct_sobre_total", "pct_en_seccion"]].to_numpy(),
                    hovertemplate=(
                        "<b>%{label}</b><br>"
                        "Usos: %{value:,.0f}<br>"
                        "% en Sección " + str(sec) + ": %{customdata[1]:.2f}%<br>"
                        "% del Total General: %{customdata[0]:.2f}%"
                        "<extra></extra>"
                    ),
                )
            ]
        )
        fig.update_layout(
            title=dict(
                text=f"Sección {sec}",
                x=0.5,
                xanchor="center",
                font=dict(size=15, color="#F7F4EA"),
            ),
            annotations=[
                dict(
                    text=f"<b>{pct_total_sec:.1f}%</b><br><span style='font-size:10px'>del total</span>",
                    x=0.5,
                    y=0.5,
                    font=dict(size=13, color="#F7F4EA"),
                    showarrow=False,
                )
            ],
            showlegend=True,
            legend=dict(
                orientation="h",
                yanchor="top",
                y=-0.05,
                xanchor="center",
                x=0.5,
            ),
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            margin=dict(t=42, b=36, l=10, r=10),
            height=300,
        )
        return fig

    secciones = tot_por_sec[col_seccion].tolist()

    # De a 2 columnas; si la última queda sola (ej: Sección 9), ocupa todo el ancho
    for i in range(0, len(secciones), 2):
        par = secciones[i : i + 2]
        if len(par) == 2:
            cols = st.columns(2)
            for j, sec in enumerate(par):
                with cols[j]:
                    st.plotly_chart(
                        _crear_fig_dona(sec),
                        use_container_width=True,
                        key=f"m6_dona_{periodo_label}_{sec}",
                    )
        else:
            sec = par[0]
            st.plotly_chart(
                _crear_fig_dona(sec),
                use_container_width=True,
                key=f"m6_dona_{periodo_label}_{sec}",
            )

def render():
    st.subheader("6. Tableros TTR (Recaudación, Tarifas y Cuadros de Usos)")

    df_all = cargar_historico()
    if df_all.empty:
        st.info("ℹ️ Todavía no hay datos cargados. Cargá al menos un mes en el **Módulo 5 (Base Matcheo TTR)**.")
        return

    periodos = sorted(df_all["periodo"].dropna().astype(str).unique().tolist(), reverse=True)

    # Selectores globales (index=0 apunta siempre al último período cargado, ej: 2026-11)
    f1, f2, f3 = st.columns([1.2, 1.2, 2])
    with f1:
        periodo_sel = st.selectbox("📅 Período principal", periodos, index=0, key="m6_per_sel")
    with f2:
        opciones_comp = ["(Ninguno)"] + [p for p in periodos if p != periodo_sel]
        periodo_comp = st.selectbox(
            "🔄 Comparar contra",
            opciones_comp,
            index=0 if len(opciones_comp) == 1 else 1,
            key="m6_per_comp",
        )
    with f3:
        st.write("")
        st.write("")
        st.caption(f"Base disponible: **{len(periodos)}** período(s) | Total registros: **{fmt_int(len(df_all))}**")

    df_cur = df_all[df_all["periodo"].astype(str) == periodo_sel].copy()
    df_prev = (
        df_all[df_all["periodo"].astype(str) == periodo_comp].copy()
        if periodo_comp != "(Ninguno)"
        else pd.DataFrame()
    )

    # KPIs principales con variación vs período comparado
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
        st.dataframe(_styler_ttr(res_grupo), width="stretch", hide_index=True)

        res_linea = (
            df_t1.groupby(["GRUPO_TARIFARIO", "LINEA_SILAS_DNGFF"], as_index=False)
            .agg(
                Usos=("USOS", "sum"),
                Recaudacion_TRSUBE=("Recaudacion_TRSUBE", "sum"),
            )
            .sort_values(["GRUPO_TARIFARIO", "LINEA_SILAS_DNGFF"])
        )

        st.markdown("**Detalle por Grupo y Línea**")
        st.dataframe(_styler_ttr(res_linea), width="stretch", hide_index=True)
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
            df_u = df_u[df_u["LINEA_SILAS_DNGFF"].astype(str).str.contains(busq_linea, case=False, na=False)]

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
            st.dataframe(estilizar_tabla(piv_u).format(fmt_u), width="stretch", hide_index=True)
            _exportar_excel(piv_u, f"cuadros_usos_{periodo_sel}.xlsx")

    # ---------------------------------------------------------
    # TABLERO 4: EVOLUCIÓN Y COMPOSICIÓN POR SECCIÓN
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
        orden_categorias = {
            "Período": periodos_evo,
            "Grupo Tarifario": ORDEN_GRUPOS,
        }

        if len(periodos_evo) == 1:
            st.caption("La evolución temporal se completará a medida que se incorporen más períodos al histórico.")

        grupo_usos = st.selectbox(
            "Grupo Tarifario — Usos",
            ["Todos", *ORDEN_GRUPOS],
            key="m6_evo_grupo_usos",
        )
        evo_usos = evo if grupo_usos == "Todos" else evo[evo["Grupo Tarifario"] == grupo_usos].copy()
        evo_usos["texto_usos"] = evo_usos["Usos"].map(lambda v: _formatear_compacto(v, es_plata=False))

        fig_usos = px.bar(
            evo_usos,
            x="Período",
            y="Usos",
            color="Grupo Tarifario",
            barmode="group",
            text="texto_usos",
            title="Cantidad de Usos por Grupo Tarifario",
            color_discrete_map=COLORES_GT,
            category_orders=orden_categorias,
            labels={"Período": "Período", "Usos": "Usos", "Grupo Tarifario": "Grupo Tarifario"},
        )
        fig_usos.update_traces(textposition="outside", cliponaxis=False)
        fig_usos.update_xaxes(type="category", categoryorder="array", categoryarray=periodos_evo)
        fig_usos.update_yaxes(title_text="Usos", tickformat=",.0f")
        _aplicar_estilo_barras(fig_usos, es_plata=False)
        st.plotly_chart(fig_usos, use_container_width=True)

        evo["texto_rec"] = evo["Recaudación"].map(lambda v: _formatear_compacto(v, es_plata=True))
        fig_rec = px.bar(
            evo,
            x="Período",
            y="Recaudación",
            color="Grupo Tarifario",
            barmode="stack",
            text="texto_rec",
            title="Recaudación TRSUBE por Grupo Tarifario",
            color_discrete_map=COLORES_GT,
            category_orders=orden_categorias,
            labels={
                "Período": "Período",
                "Recaudación": "Recaudación ($)",
                "Grupo Tarifario": "Grupo Tarifario",
            },
        )
        fig_rec.update_traces(textposition="inside", insidetextanchor="middle")
        fig_rec.update_xaxes(type="category", categoryorder="array", categoryarray=periodos_evo)
        fig_rec.update_yaxes(title_text="Recaudación ($)", tickformat=",.0f")
        _aplicar_estilo_barras(fig_rec, es_plata=True)
        st.plotly_chart(fig_rec, use_container_width=True)

        st.divider()
        render_grilla_donas_seccion(
            df_cur,
            col_seccion="final_seccion",
            col_gt="GRUPO_TARIFARIO",
            col_usos="USOS",
            periodo_label=periodo_sel,
        )
