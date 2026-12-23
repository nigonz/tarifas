import io
import os
import duckdb
import pandas as pd
import streamlit as st

# Rutas del histórico (ajustá si en tu repo se llaman distinto)
PARQUET_PATH = "ttr_data/historico_ttr.parquet"
DUCKDB_PATH = "ttr_data/ttr_aria.duckdb"
TABLA_DUCK = "historico_ttr"

# Columnas útiles de negocio (sin ~130 columnas one-hot ni auxiliares)
COLUMNAS_LIMPIAS = [
    "LINEA_SILAS_DNGFF",
    "ID_LINEA",
    "RAMAL",
    "PROVINCIA",
    "MUNICIPIO",
    "GRUPO_TARIFARIO",
    "DOMINIO",
    "ENERGIA",
    "TARIFA",
    "DEBITADO",
    "USOS",
    "TipoServicio",
    "compilado_ts",
    "final_seccion",
    "SubSeccion",
    "sin_nominalizar",
    "PASES",
    "FILTRO_1",
    "Año",
    "Resolucion",
    "CONCAT_MACHEO2",
    "TARIFA BASE ITG TRSUBE_FINAL",
    "Recaudacion_TRSUBE",
    "periodo",
]


def _filtrar_columnas_limpias(df: pd.DataFrame) -> pd.DataFrame:
    """Devuelve solo las columnas de negocio presentes en el DataFrame (sin OHE)."""
    cols_presentes = [c for c in COLUMNAS_LIMPIAS if c in df.columns]
    return df[cols_presentes].copy() if cols_presentes else df.copy()


def _guardar_parquet_y_duckdb(df: pd.DataFrame):
    os.makedirs(os.path.dirname(PARQUET_PATH), exist_ok=True)
    df.to_parquet(PARQUET_PATH, index=False)
    con = duckdb.connect(DUCKDB_PATH)
    try:
        con.execute(
            f"CREATE OR REPLACE TABLE {TABLA_DUCK} AS SELECT * FROM read_parquet('{PARQUET_PATH}')"
        )
    finally:
        con.close()


def cargar_historico() -> pd.DataFrame:
    """Carga el histórico desde Parquet (o DuckDB como respaldo). Requerida por m6_tableros_ttr.py."""
    if os.path.exists(PARQUET_PATH):
        try:
            df = pd.read_parquet(PARQUET_PATH)
            if "periodo" in df.columns:
                df["periodo"] = df["periodo"].astype(str).str.strip()
            return df
        except Exception as e:
            st.error(f"Error al leer {PARQUET_PATH}: {e}")
            return pd.DataFrame()

    if os.path.exists(DUCKDB_PATH):
        try:
            con = duckdb.connect(DUCKDB_PATH, read_only=True)
            try:
                df = con.execute(f"SELECT * FROM {TABLA_DUCK}").df()
            finally:
                con.close()
            if "periodo" in df.columns:
                df["periodo"] = df["periodo"].astype(str).str.strip()
            return df
        except Exception:
            return pd.DataFrame()

    return pd.DataFrame()


def render_descargas_y_restauracion():
    """Bloque de restauración/merge del Parquet y exportación limpia a Excel (sin OHE)."""
    st.markdown("#### 📤 Restaurar / Fusionar Histórico (`.parquet`)")
    st.caption(
        "Si se reinició Streamlit Cloud o querés sumar un histórico previo guardado en tu PC, "
        "subilo acá: se fusiona con los períodos actuales sin duplicar meses."
    )

    up_parquet = st.file_uploader(
        "Subir `historico_ttr.parquet` acumulado",
        type=["parquet"],
        key="m5_up_historico_parquet",
    )

    if up_parquet is not None:
        if st.button("🔄 Fusionar con el histórico actual", key="m5_btn_merge_parquet"):
            try:
                df_subido = pd.read_parquet(up_parquet)
                if "periodo" not in df_subido.columns:
                    st.error("❌ El archivo subido no tiene la columna `periodo`.")
                else:
                    df_subido["periodo"] = df_subido["periodo"].astype(str).str.strip()
                    df_local = cargar_historico()

                    if not df_local.empty and "periodo" in df_local.columns:
                        periodos_local = set(df_local["periodo"].unique())
                        df_solo_backup = df_subido[~df_subido["periodo"].isin(periodos_local)].copy()
                        df_merged = pd.concat([df_solo_backup, df_local], ignore_index=True)
                    else:
                        df_merged = df_subido.copy()

                    df_merged = _filtrar_columnas_limpias(df_merged)
                    _guardar_parquet_y_duckdb(df_merged)

                    periodos_finales = sorted(df_merged["periodo"].unique().tolist())
                    st.success(
                        f"✅ Histórico actualizado: **{len(df_merged):,}** filas | "
                        f"Períodos ({len(periodos_finales)}): {', '.join(periodos_finales)}"
                    )
                    st.rerun()
            except Exception as e:
                st.error(f"❌ Error al leer o fusionar el `.parquet`: {e}")

    with st.expander("📄 Convertir Histórico a Excel (.xlsx) — Bajo demanda (Limpio sin OHE)", expanded=False):
        st.caption(
            "Genera el Excel únicamente con las columnas útiles de negocio (sin columnas one-hot), "
            "usando `xlsxwriter` en modo `constant_memory`."
        )
        if st.button("⚙️ Generar Excel histórico limpio (.xlsx)", key="m5_btn_gen_xlsx_limpio"):
            df_exp = cargar_historico()
            if df_exp.empty:
                st.warning("⚠️ Todavía no hay datos en el histórico para exportar.")
            else:
                with st.spinner("Generando Excel limpio..."):
                    df_exp = _filtrar_columnas_limpias(df_exp)
                    buf = io.BytesIO()
                    with pd.ExcelWriter(
                        buf,
                        engine="xlsxwriter",
                        engine_kwargs={"options": {"constant_memory": True}},
                    ) as writer:
                        df_exp.to_excel(writer, index=False, sheet_name="Historico_TTR")

                    st.download_button(
                        label=f"⬇️ Descargar historico_ttr_limpio.xlsx ({len(df_exp):,} filas)",
                        data=buf.getvalue(),
                        file_name="historico_ttr_limpio.xlsx",
                        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                        key="m5_dl_xlsx_limpio",
                    )
