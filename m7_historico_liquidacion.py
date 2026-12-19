import io
import os
import pandas as pd
import streamlit as st

HIST_DIR = r"C:\Users\Nigonz\ttr_data"
HIST_LIQ_PATH = os.path.join(HIST_DIR, "historico_liquidacion.parquet")

MESES_ABREV = {
    1: "ENE", 2: "FEB", 3: "MAR", 4: "ABR", 5: "MAY", 6: "JUN",
    7: "JUL", 8: "AGO", 9: "SEP", 10: "OCT", 11: "NOV", 12: "DIC",
}

ORDEN_COLUMNAS = [
    "CONCATATS",
    "CONCATLIQUIDAC",
    "Año TS Sin IVA",
    "Mes TS Sin IVA",
    "PERIODO",
    "Año Liquidacion",
    "Mes Liquidacion",
    "Provincia",
    "Municipio",
    "CUIT",
    "Razon Social",
    "LINEA SILAS",
    "LINEA NNSS",
    "GT",
    "Cantidad de Boletos",
    "Recaudación s/ IVA",
    "Recaudación c/ IVA",
    "ATS",
    "BI",
    "BE",
]

COLS_NUMERICAS = [
    "Cantidad de Boletos",
    "Recaudación s/ IVA",
    "Recaudación c/ IVA",
    "ATS",
    "BI",
    "BE",
]


def _cargar_base():
    if os.path.exists(HIST_LIQ_PATH):
        return pd.read_parquet(HIST_LIQ_PATH)
    return pd.DataFrame(columns=ORDEN_COLUMNAS)


def _guardar_base(df: pd.DataFrame):
    os.makedirs(HIST_DIR, exist_ok=True)
    df.to_parquet(HIST_LIQ_PATH, index=False)


def _normalizar_excel_historico(df_raw: pd.DataFrame) -> pd.DataFrame:
    df = df_raw.copy()
    df.columns = [str(c).strip() for c in df.columns]

    # Asegura que existan las 20 columnas esperadas
    for col in ORDEN_COLUMNAS:
        if col not in df.columns:
            df[col] = 0.0 if col in COLS_NUMERICAS else ""

    for col in COLS_NUMERICAS:
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)

    for col in ["Año TS Sin IVA", "PERIODO", "Año Liquidacion"]:
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)

    for col in ["CONCATATS", "CONCATLIQUIDAC", "Mes TS Sin IVA", "Mes Liquidacion",
                "Provincia", "Municipio", "CUIT", "Razon Social", "LINEA SILAS", "LINEA NNSS", "GT"]:
        df[col] = df[col].astype("string").str.strip().fillna("")

    return df[ORDEN_COLUMNAS]


def _construir_periodo_desde_m4(agrupado_be: pd.DataFrame, nom_gt: pd.DataFrame, cfg: dict, anio_liq: int, mes_liq_num: int) -> pd.DataFrame:
    iva = float(cfg["IVA"])
    anio_ts = int(cfg["ANIO"])
    mes_archivo = str(cfg["MES_ARCHIVO"])  # formato MMAAAA
    mes_ts_num = int(mes_archivo[:2]) if len(mes_archivo) >= 2 and mes_archivo[:2].isdigit() else 1
    mes_ts_abrev = MESES_ABREV.get(mes_ts_num, cfg["MES_NOMBRE"][:3].upper())
    mes_liq_abrev = MESES_ABREV.get(mes_liq_num, "ENE")

    concat_ats = f"{mes_ts_num:02d}-{anio_ts}"
    concat_liq = f"{anio_liq}{mes_liq_abrev}"

    base = agrupado_be.copy()
    nom = nom_gt[["ID_LINEA", "CUIT CON GUION", "RAZON_SOCIAL", "GT"]].copy()
    nom["ID_LINEA"] = pd.to_numeric(nom["ID_LINEA"], errors="coerce")
    nom = nom.dropna(subset=["ID_LINEA"]).drop_duplicates(subset=["ID_LINEA"])

    base["ID_LINEA"] = pd.to_numeric(base["ID_LINEA"], errors="coerce")
    merged = base.merge(nom, on="ID_LINEA", how="left")

    df_out = pd.DataFrame({
        "CONCATATS": concat_ats,
        "CONCATLIQUIDAC": concat_liq,
        "Año TS Sin IVA": anio_ts,
        "Mes TS Sin IVA": mes_ts_abrev,
        "PERIODO": mes_ts_num,
        "Año Liquidacion": int(anio_liq),
        "Mes Liquidacion": mes_liq_abrev,
        "Provincia": merged["PROVINCIA"].astype("string").fillna(""),
        "Municipio": merged["MUNICIPIO"].astype("string").fillna(""),
        "CUIT": merged["CUIT CON GUION"].astype("string").fillna(""),
        "Razon Social": merged["RAZON_SOCIAL"].astype("string").fillna(""),
        "LINEA SILAS": merged["Linea SILAS DNGFF"].astype("string").fillna(""),
        "LINEA NNSS": merged["ID_LINEA"].fillna(0).astype(int).astype(str),
        "GT": merged["GT"].astype("string").fillna(""),
        "Cantidad de Boletos": pd.to_numeric(merged["CANTIDAD_USOS"], errors="coerce").fillna(0.0).round(2),
        "Recaudación s/ IVA": (pd.to_numeric(merged["MONTO"], errors="coerce").fillna(0.0) / iva).round(2),
        "Recaudación c/ IVA": pd.to_numeric(merged["MONTO"], errors="coerce").fillna(0.0).round(2),
        "ATS": pd.to_numeric(merged["COMP. ATS s/IVA"], errors="coerce").fillna(0.0).round(2),
        "BI": pd.to_numeric(merged["COMP. ITG s/IVA"], errors="coerce").fillna(0.0).round(2),
        "BE": pd.to_numeric(merged["COMP. BE s/IVA"], errors="coerce").fillna(0.0).round(2),
    })

    return df_out[ORDEN_COLUMNAS]


def render():
    st.subheader("7. Histórico Consolidado de Liquidación por Línea (20 columnas)")
    st.caption(
        "Mantiene tu histórico consolidado (`CONCATATS`, `CONCATLIQUIDAC`, `ATS`, `BI`, `BE`, `Recaudación`) "
        "en formato Parquet local y permite anexar cada nuevo mes directo desde el **Módulo 4**."
    )

    df_hist = _cargar_base()

    # --- 1. CARGA INICIAL / REEMPLAZO DESDE EXCEL ---
    with st.expander("📤 Cargar o reemplazar base histórica inicial desde Excel (.xlsx)", expanded=df_hist.empty):
        f_hist = st.file_uploader("Subí tu Excel histórico actual (20 columnas)", type=["xlsx"], key="up_hist_liq")
        if f_hist is not None:
            xls = pd.ExcelFile(f_hist, engine="openpyxl")
            hoja = st.selectbox("Hoja a importar:", xls.sheet_names, key="sel_hoja_hist_liq")
            if st.button("💾 Importar Excel como base histórica", width="stretch"):
                with st.spinner("Leyendo y normalizando base histórica..."):
                    df_raw = pd.read_excel(xls, sheet_name=hoja)
                    df_norm = _normalizar_excel_historico(df_raw)
                    _guardar_base(df_norm)
                    st.success(f"✅ Base importada: {len(df_norm):,} filas guardadas en `{HIST_LIQ_PATH}`.".replace(",", "."))
                    st.rerun()

    # --- 2. ANEXAR NUEVO PERÍODO DESDE M4 ---
    st.divider()
    st.markdown("#### ➕ Anexar período actual desde Módulo 4")
    if st.session_state.get("agrupado_be") is None or st.session_state.get("nom_gt") is None:
        st.info("⚠️ Para anexar el mes actual, primero corré el **Módulo 2** y el **Módulo 4 (BE, TMP & Health Check)**.")
    else:
        cfg = st.session_state["cfg"]
        c1, c2, c3 = st.columns([1, 1, 2])
        with c1:
            anio_liq = st.number_input("Año Liquidación", min_value=2020, max_value=2035, value=int(cfg["ANIO"]), step=1, key="hl_anio_liq")
        with c2:
            mes_liq_num = st.selectbox(
                "Mes Liquidación",
                list(MESES_ABREV.keys()),
                format_func=lambda m: f"{m:02d} - {MESES_ABREV[m]}",
                index=min(int(cfg["MES_ARCHIVO"][:2]), 12) - 1 if len(str(cfg["MES_ARCHIVO"])) >= 2 else 0,
                key="hl_mes_liq",
            )
        with c3:
            st.write("")
            st.write("")
            if st.button("🚀 Anexar / Actualizar período actual al Histórico", type="primary", width="stretch"):
                df_nuevo = _construir_periodo_desde_m4(
                    st.session_state["agrupado_be"],
                    st.session_state["nom_gt"],
                    cfg,
                    int(anio_liq),
                    int(mes_liq_num),
                )
                clave_ats = df_nuevo["CONCATATS"].iloc[0]
                if not df_hist.empty:
                    # Evita duplicados reemplazando solo el período que se está cargando
                    df_sin_actual = df_hist[df_hist["CONCATATS"] != clave_ats]
                    df_comb = pd.concat([df_sin_actual, df_nuevo], ignore_index=True)
                else:
                    df_comb = df_nuevo

                _guardar_base(df_comb)
                st.success(f"✅ Período **{clave_ats}** anexado/actualizado ({len(df_nuevo)} líneas).")
                st.rerun()

    # --- 3. VISTA PREVIA Y DESCARGA ---
    if not df_hist.empty:
        st.divider()
        periodos = sorted(df_hist["CONCATATS"].dropna().unique().tolist())
        m1, m2, m3 = st.columns(3)
        m1.metric("Filas totales en histórico", f"{len(df_hist):,}".replace(",", "."))
        m2.metric("Períodos distintos (CONCATATS)", len(periodos))
        m3.metric("Último período", periodos[-1] if periodos else "-")

        filtro_per = st.multiselect("Filtrar períodos para vista previa:", periodos, default=periodos[-1:] if periodos else [])
        df_ver = df_hist[df_hist["CONCATATS"].isin(filtro_per)] if filtro_per else df_hist
        st.dataframe(df_ver.head(200), width="stretch", hide_index=True)

        buf = io.BytesIO()
        df_hist.to_excel(buf, index=False, engine="openpyxl")
        st.download_button(
            label="⬇️ Descargar Histórico Consolidado (.xlsx)",
            data=buf.getvalue(),
            file_name="Historico_Liquidacion_Consolidado.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            width="stretch",
        )
