import gc
import io
import os
import tempfile
import pandas as pd
import streamlit as st


def _resolver_dir_historico() -> str:
    base_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ttr_data")
    try:
        os.makedirs(base_dir, exist_ok=True)
        return base_dir
    except OSError:
        fallback = os.path.join(tempfile.gettempdir(), "ttr_data")
        os.makedirs(fallback, exist_ok=True)
        return fallback


HIST_DIR = _resolver_dir_historico()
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

COLS_TEXTO = [
    "CONCATATS",
    "CONCATLIQUIDAC",
    "Mes TS Sin IVA",
    "Mes Liquidacion",
    "Provincia",
    "Municipio",
    "CUIT",
    "Razon Social",
    "LINEA SILAS",
    "LINEA NNSS",
    "GT",
]

COLS_ENTEROS = [
    "Año TS Sin IVA",
    "PERIODO",
    "Año Liquidacion",
]

COLS_NUMERICAS = [
    "Cantidad de Boletos",
    "Recaudación s/ IVA",
    "Recaudación c/ IVA",
    "ATS",
    "BI",
    "BE",
]


def _preparar_para_parquet(df: pd.DataFrame) -> pd.DataFrame:
    """Convierte columnas object mixtas a string para evitar errores de PyArrow al guardar Parquet."""
    df_out = df.copy()
    for col in df_out.select_dtypes(include=["object"]).columns:
        df_out[col] = df_out[col].where(df_out[col].isna(), df_out[col].astype(str))
    return df_out


def _limpiar_texto_serie(s: pd.Series) -> pd.Series:
    return (
        s.fillna("")
        .astype(str)
        .str.strip()
        .replace({"nan": "", "NaN": "", "None": "", "<NA>": ""})
    )


def _normalizar_concat_ats(valor: str) -> str:
    """Normaliza '01-2026' -> '1-2026' para coincidir con el formato de Base_Usos_Reca."""
    texto = str(valor).strip()
    if "-" in texto:
        partes = texto.split("-", 1)
        if partes[0].isdigit() and partes[1].isdigit():
            return f"{int(partes[0])}-{int(partes[1])}"
    return texto


def _df_a_parquet_bytes(df: pd.DataFrame) -> bytes:
    buf = io.BytesIO()
    _preparar_para_parquet(df).to_parquet(buf, engine="pyarrow", index=False)
    return buf.getvalue()


import io
import math
import pandas as pd
import xlsxwriter


def _df_a_excel_bytes_liviano(df: pd.DataFrame, sheet_name: str = "Historico_TTR") -> bytes:
    """
    Exporta un DataFrame a Excel (.xlsx) usando xlsxwriter en constant_memory,
    escribiendo fila por fila con tipos nativos de Python para evitar que
    queden columnas vacías.
    """
    buf = io.BytesIO()
    workbook = xlsxwriter.Workbook(buf, {"in_memory": True, "constant_memory": True})
    worksheet = workbook.add_worksheet(sheet_name[:31])

    # Escribir encabezados (fila 0)
    columnas = [str(c) for c in df.columns]
    for col_idx, col_name in enumerate(columnas):
        worksheet.write(0, col_idx, col_name)

    # Escribir filas secuencialmente con valores nativos (itertuples es rápido y liviano)
    for row_idx, row in enumerate(df.itertuples(index=False, name=None), start=1):
        for col_idx, val in enumerate(row):
            if val is None:
                continue
            # Evitar NaN / NaT / Inf que cortan o corrompen la escritura
            if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
                continue
            if pd.isna(val):
                continue
            # Convertir tipos numpy/pandas a nativos de Python
            if hasattr(val, "item"):
                val = val.item()
            elif isinstance(val, (pd.Timestamp,)):
                val = val.strftime("%Y-%m-%d %H:%M:%S")
            worksheet.write(row_idx, col_idx, val)

    workbook.close()
    return buf.getvalue()


def _cargar_base() -> pd.DataFrame:
    if os.path.exists(HIST_LIQ_PATH):
        return pd.read_parquet(HIST_LIQ_PATH)
    return pd.DataFrame(columns=ORDEN_COLUMNAS)


def _guardar_base(df: pd.DataFrame):
    os.makedirs(HIST_DIR, exist_ok=True)
    _preparar_para_parquet(df).to_parquet(HIST_LIQ_PATH, engine="pyarrow", index=False)


def _normalizar_excel_historico(df_raw: pd.DataFrame) -> pd.DataFrame:
    df = df_raw.copy()
    df.columns = [str(c).strip() for c in df.columns]

    for col in ORDEN_COLUMNAS:
        if col not in df.columns:
            df[col] = 0.0 if col in COLS_NUMERICAS else (0 if col in COLS_ENTEROS else "")

    for col in COLS_NUMERICAS:
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)

    for col in COLS_ENTEROS:
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype("int64")

    for col in COLS_TEXTO:
        df[col] = _limpiar_texto_serie(df[col])

    df["CONCATATS"] = df["CONCATATS"].map(_normalizar_concat_ats)
    return df[ORDEN_COLUMNAS]


def _construir_periodo_desde_m4(
    agrupado_be: pd.DataFrame,
    nom_gt: pd.DataFrame,
    cfg: dict,
    anio_liq: int,
    mes_liq_num: int,
) -> pd.DataFrame:
    iva = float(cfg["IVA"])
    anio_ts = int(cfg["ANIO"])
    mes_archivo = str(cfg["MES_ARCHIVO"])  # formato MMAAAA
    mes_ts_num = int(mes_archivo[:2]) if len(mes_archivo) >= 2 and mes_archivo[:2].isdigit() else 1
    mes_ts_abrev = MESES_ABREV.get(mes_ts_num, cfg["MES_NOMBRE"][:3].upper())
    mes_liq_abrev = MESES_ABREV.get(mes_liq_num, "ENE")

    # Formato M-AAAA (ej: 1-2026) igual que en Base_Usos_Reca
    concat_ats = f"{mes_ts_num}-{anio_ts}"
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
        "Provincia": _limpiar_texto_serie(merged["PROVINCIA"]),
        "Municipio": _limpiar_texto_serie(merged["MUNICIPIO"]),
        "CUIT": _limpiar_texto_serie(merged["CUIT CON GUION"]),
        "Razon Social": _limpiar_texto_serie(merged["RAZON_SOCIAL"]),
        "LINEA SILAS": _limpiar_texto_serie(merged["Linea SILAS DNGFF"]),
        "LINEA NNSS": merged["ID_LINEA"].fillna(0).astype("int64").astype(str),
        "GT": _limpiar_texto_serie(merged["GT"]),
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
        "en formato Parquet y permite anexar cada nuevo mes directo desde el **Módulo 4**."
    )

    df_hist = _cargar_base()

    # --- 1. CARGA INICIAL / REEMPLAZO DESDE EXCEL ---
    with st.expander("📤 Cargar o reemplazar base histórica inicial desde Excel (.xlsx)", expanded=df_hist.empty):
        f_hist = st.file_uploader("Subí tu Excel histórico actual (20 columnas)", type=["xlsx"], key="up_hist_liq")
        if f_hist is not None:
            xls = pd.ExcelFile(f_hist, engine="openpyxl")
            idx_default = xls.sheet_names.index("Base_Usos_Reca") if "Base_Usos_Reca" in xls.sheet_names else 0
            hoja = st.selectbox("Hoja a importar:", xls.sheet_names, index=idx_default, key="sel_hoja_hist_liq")
            if st.button("💾 Importar Excel como base histórica", width="stretch"):
                with st.spinner("Leyendo y normalizando base histórica..."):
                    df_raw = pd.read_excel(xls, sheet_name=hoja)
                    df_norm = _normalizar_excel_historico(df_raw)
                    _guardar_base(df_norm)
                    st.session_state.pop("m7_excel_historico", None)
                    gc.collect()
                    st.success(f"✅ Base importada: {len(df_norm):,} filas guardadas.".replace(",", "."))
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
                    concat_norm = df_hist["CONCATATS"].map(_normalizar_concat_ats)
                    df_sin_actual = df_hist[concat_norm != clave_ats]
                    df_comb = pd.concat([df_sin_actual, df_nuevo], ignore_index=True)
                else:
                    df_comb = df_nuevo

                _guardar_base(df_comb)
                st.session_state.pop("m7_excel_historico", None)
                gc.collect()
                st.success(f"✅ Período **{clave_ats}** anexado/actualizado ({len(df_nuevo)} líneas).")
                st.rerun()

    # --- 3. VISTA PREVIA Y DESCARGAS ---
    if not df_hist.empty:
        st.divider()
        periodos = sorted(df_hist["CONCATATS"].dropna().astype(str).unique().tolist())
        m1, m2, m3 = st.columns(3)
        m1.metric("Filas totales en histórico", f"{len(df_hist):,}".replace(",", "."))
        m2.metric("Períodos distintos (CONCATATS)", len(periodos))
        m3.metric("Último período", periodos[-1] if periodos else "-")

        filtro_per = st.multiselect(
            "Filtrar períodos para vista previa:",
            periodos,
            default=periodos[-1:] if periodos else [],
        )
        df_ver = df_hist[df_hist["CONCATATS"].isin(filtro_per)] if filtro_per else df_hist
        st.dataframe(df_ver.head(200), width="stretch", hide_index=True)

        st.markdown("#### 📥 Descargas del Histórico de Liquidación")
        st.download_button(
            label="⬇️ Descargar historico_liquidacion.parquet",
            data=_df_a_parquet_bytes(df_hist),
            file_name="historico_liquidacion.parquet",
            mime="application/octet-stream",
            width="stretch",
        )

        with st.expander("🧾 Convertir Histórico a Excel (.xlsx) — Bajo demanda"):
            st.caption(
                "El Excel se genera únicamente cuando hacés clic en el botón "
                "(usando xlsxwriter en modo constant_memory para no saturar la RAM en Streamlit Cloud)."
            )
            if st.button("⚙️ Generar Excel consolidado (.xlsx)", key="btn_gen_xls_m7", width="stretch"):
                with st.spinner("Generando Excel consolidado..."):
                    st.session_state["m7_excel_historico"] = _df_a_excel_bytes_liviano(
                        df_hist, sheet_name="Base_Usos_Reca"
                    )
                    gc.collect()

            if st.session_state.get("m7_excel_historico") is not None:
                st.download_button(
                    label="⬇️ Descargar Historico_Liquidacion_Consolidado.xlsx",
                    data=st.session_state["m7_excel_historico"],
                    file_name="Historico_Liquidacion_Consolidado.xlsx",
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    width="stretch",
                )
