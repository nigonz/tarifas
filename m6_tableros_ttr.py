import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
import pandas as pd

# Paleta oscura consistente con la consola TTR
COLORES_GT = {
    "SGI": "#0E7C6B",
    "SGIKM": "#E36414",
    "SGII": "#C8B9A0",
}


def _formatear_millones(valor: float, es_plata: bool = False) -> str:
    """Formato corto y legible para etiquetas sobre barras."""
    prefijo = "$ " if es_plata else ""
    if abs(valor) >= 1e9:
        return f"{prefijo}{valor / 1e9:,.1f} B".replace(",", "X").replace(".", ",").replace("X", ".")
    if abs(valor) >= 1e6:
        return f"{prefijo}{valor / 1e6:,.1f} M".replace(",", "X").replace(".", ",").replace("X", ".")
    if abs(valor) >= 1e3:
        return f"{prefijo}{valor / 1e3:,.0f} mil".replace(",", ".")
    return f"{prefijo}{valor:,.0f}".replace(",", ".")


def _aplicar_estilo_barras(fig: go.Figure, es_plata: bool = False):
    """Pone leyenda horizontal arriba (sin recortes) y formato consistente."""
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


def render_grilla_donas_seccion(
    df_periodo: pd.DataFrame,
    col_seccion: str = "final_seccion",
    col_gt: str = "GRUPO_TARIFARIO",
    col_usos: str = "CANTIDAD_USOS",
    periodo_label: str = "",
):
    """
    Grilla de tortitas (donas): 1 por cada sección con usos > 0.
    - Cada porción muestra la proporción de SGI / SGIKM / SGII dentro de esa sección.
    - El título y el centro muestran qué % representa esa sección sobre el TOTAL GENERAL.
    """
    df = df_periodo.copy()
    df[col_usos] = pd.to_numeric(df[col_usos], errors="coerce").fillna(0)
    df[col_gt] = df[col_gt].astype(str).str.strip()
    df[col_seccion] = df[col_seccion].astype(str).str.strip()

    agg = (
        df.groupby([col_seccion, col_gt], as_index=False)[col_usos]
        .sum()
    )
    total_general = float(agg[col_usos].sum())
    if total_general <= 0:
        st.info("No hay usos para graficar en el período seleccionado.")
        return

    # Ordenar secciones numéricamente cuando corresponda (0, 1, 2, ..., 9)
    tot_por_sec = (
        agg.groupby(col_seccion, as_index=False)[col_usos]
        .sum()
        .rename(columns={col_usos: "usos_sec"})
    )
    tot_por_sec = tot_por_sec[tot_por_sec["usos_sec"] > 0].copy()
    tot_por_sec["_ord"] = pd.to_numeric(tot_por_sec[col_seccion], errors="coerce")
    tot_por_sec = tot_por_sec.sort_values(by=["_ord", col_seccion]).drop(columns=["_ord"])

    st.markdown(f"#### Composición de Usos por Sección y GT — `{periodo_label}`")
    st.caption(
        "Cada tortita muestra la proporción de **SGI / SGIKM / SGII** dentro de esa sección; "
        "el centro indica qué **% del Total General** concentra la sección."
    )

    secciones = tot_por_sec[col_seccion].tolist()
    cols_por_fila = 3

    for i in range(0, len(secciones), cols_por_fila):
        cols = st.columns(cols_por_fila)
        for j, sec in enumerate(secciones[i : i + cols_por_fila]):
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
            with cols[j]:
                st.plotly_chart(fig, use_container_width=True)
