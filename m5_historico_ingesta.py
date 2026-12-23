import datetime
import gc
import io
import os
import re
import tempfile
import unicodedata
import duckdb
import openpyxl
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


DIR_HISTORICO = _resolver_dir_historico()
PATH_PARQUET = os.path.join(DIR_HISTORICO, "historico_ttr.parquet")
PATH_DUCKDB = os.path.join(DIR_HISTORICO, "ttr_aria.duckdb")

COLUMNAS_UTIL_ORDEN = [
    "LINEA_SILAS_DNGFF",
    "ID_LINEA",
    "RAMAL",
    "PROVINCIA",
    "MUNICIPIO",
    "GRUPO_TARIFARIO",
    "DOMINIO",
    "ENERGIA",
    "ENERGIA_COD",
    "ENERGIA_TXT",
    "CONTRATO",
    "TARIFA",
    "DEBITADO",
    "USOS",
    "LaPlata",
    "TipoServicio",
    "compilado_ts",
    "compilado_tt",
    "compilado_seccion",
    "final_seccion",
    "SubSeccion",
    "sin_nominalizar",
    "PASES",
    "FILTRO_1",
    "norm_por_Tarifa",
    "Año",
    "Resolucion",
    "CONCAT_MACHEO3",
    "TARIFA BASE ITG TRSUBE_FINAL",
    "Recaudacion_TRSUBE",
    "CONCAT_MACHEO2",
]

COLS_TEXTO = [
    "LINEA_SILAS_DNGFF",
    "ID_LINEA",
    "RAMAL",
    "PROVINCIA",
    "MUNICIPIO",
    "GRUPO_TARIFARIO",
    "DOMINIO",
    "ENERGIA_COD",
    "ENERGIA_TXT",
    "TipoServicio",
    "compilado_ts",
    "compilado_tt",
    "SubSeccion",
    "norm_por_Tarifa",
    "Resolucion",
    "CONCAT_MACHEO2",
    "CONCAT_MACHEO3",
]

COLS_ENTERO = [
    "ENERGIA",
    "CONTRATO",
    "USOS",
    "LaPlata",
    "compilado_seccion",
    "final_seccion",
    "sin_nominalizar",
    "PASES",
    "FILTRO_1",
    "Año",
]

COLS_DECIMAL = [
    "TARIFA",
    "DEBITADO",
    "TARIFA BASE ITG TRSUBE_FINAL",
    "Recaudacion_TRSUBE",
]

COLS_METADATA = ["periodo", "fecha_de_carga", "nombre_de_archivo"]

fmt_int = lambda x: f"{x:,.0f}".replace(",", ".")
fmt_pesos = lambda x: f"$ {x:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")

MESES = {
    "enero": 1, "ene": 1,
    "febrero": 2, "feb": 2,
    "marzo": 3, "mar": 3,
    "abril": 4, "abr": 4,
    "mayo": 5, "may": 5,
    "junio": 6, "jun": 6,
    "julio": 7, "jul": 7,
    "agosto": 8, "ago": 8,
    "septiembre": 9, "sept": 9, "sep": 9,
    "octubre": 10, "oct": 10,
    "noviembre": 11, "nov": 11,
    "diciembre": 12, "dic": 12,
}


def _filtrar_columnas_limpias(df: pd.DataFrame, incluir_meta: bool = True) -> pd.DataFrame:
    """Devuelve solo las columnas útiles de negocio (sin one-hot ni auxiliares)."""
    cols_base = list(COLUMNAS_UTIL_ORDEN)
    if incluir_meta:
        cols_base.extend(COLS_METADATA)
    elif "periodo" not in cols_base:
        cols_base.append("periodo")
    cols_presentes = [c for c in cols_base if c in df.columns]
    return df[cols_presentes].copy() if cols_presentes else df.copy()


def _df_a_parquet_bytes(df: pd.DataFrame) -> bytes:
    buf = io.BytesIO()
    df.to_parquet(buf, engine="pyarrow", index=False)
    return buf.getvalue()


def _df_a_excel_bytes_liviano(df: pd.DataFrame, sheet_name: str = "Historico_TTR") -> bytes:
    buf = io.BytesIO()
    with pd.ExcelWriter(
        buf,
        engine="xlsxwriter",
        engine_kwargs={"options": {"constant_memory": True}},
    ) as writer:
        df.to_excel(writer, index=False, sheet_name=sheet_name)
    return buf.getvalue()


def _nombre_columna_normalizado(nombre: str) -> str:
    nombre = str(nombre).replace("ñ", "n").replace("Ñ", "N")
    nombre = unicodedata.normalize("NFKD", nombre).encode("ascii", "ignore").decode("ascii")
    return re.sub(r"[^a-z0-9]+", "_", nombre.lower()).strip("_")


def _periodo_valido(periodo: str) -> bool:
    try:
        return len(periodo) == 7 and datetime.datetime.strptime(periodo, "%Y-%m").strftime("%Y-%m") == periodo
    except ValueError:
        return False


def _periodo_desde_valor(valor):
    if isinstance(valor, (datetime.datetime, datetime.date, pd.Timestamp)):
        return f"{valor.year:04d}-{valor.month:02d}"
    if pd.isna(valor):
        return None

    texto = str(valor).strip()
    if texto.endswith(".0") and texto[:-2].isdigit():
        texto = texto[:-2]

    coincidencia = re.search(r"(?<!\d)(\d{4})[-/](\d{1,2})(?!\d)", texto)
    if coincidencia:
        anio, mes = map(int, coincidencia.groups())
    else:
        fecha = re.match(r"^\s*\d{1,2}[-/](\d{1,2})[-/](\d{4})(?:\D|$)", texto)
        if fecha:
            mes, anio = int(fecha.group(1)), int(fecha.group(2))
        else:
            mes_anio = re.search(r"(?<!\d)(\d{1,2})[-/](\d{4})(?!\d)", texto)
            if mes_anio:
                mes, anio = int(mes_anio.group(1)), int(mes_anio.group(2))
            elif re.fullmatch(r"\d{6}", texto):
                if 1000 <= int(texto[:4]) <= 9999 and 1 <= int(texto[4:]) <= 12:
                    anio, mes = int(texto[:4]), int(texto[4:])
                elif 1 <= int(texto[:2]) <= 12 and 1000 <= int(texto[2:]) <= 9999:
                    mes, anio = int(texto[:2]), int(texto[2:])
                else:
                    return None
            else:
                return None

    if 1 <= mes <= 12 and 1 <= anio <= 9999:
        return f"{anio:04d}-{mes:02d}"
    return None


def _mes_numero(valor):
    if pd.isna(valor):
        return None
    texto = _nombre_columna_normalizado(valor)
    if texto.isdigit():
        mes = int(texto)
        return mes if 1 <= mes <= 12 else None
    return MESES.get(texto)


def _es_columna_periodo(nombre: str) -> bool:
    nombre = _nombre_columna_normalizado(nombre)
    return (
        "period" in nombre
        or nombre in {"date", "fecha", "mes_ano", "mes_anio", "year_month", "yyyymm"}
        or (nombre.startswith("fecha") and "carga" not in nombre)
    )


def _periodos_detectados_dataframe(df: pd.DataFrame) -> list:
    if df is None or df.empty:
        return []

    periodos = set()
    columnas = {_nombre_columna_normalizado(col): col for col in df.columns}

    for nombre, columna in columnas.items():
        if _es_columna_periodo(nombre):
            for valor in df[columna].dropna().unique():
                periodo = _periodo_desde_valor(valor)
                if periodo:
                    periodos.add(periodo)

    columna_anio = next((col for nombre, col in columnas.items() if nombre in {"anio", "ano", "year"}), None)
    columna_mes = next((col for nombre, col in columnas.items() if nombre in {"mes", "month"}), None)
    if columna_anio is not None and columna_mes is not None:
        for anio_raw, mes_raw in zip(df[columna_anio], df[columna_mes]):
            try:
                anio = int(float(anio_raw))
            except (TypeError, ValueError):
                continue
            mes = _mes_numero(mes_raw)
            if mes and 1 <= anio <= 9999:
                periodos.add(f"{anio:04d}-{mes:02d}")

    return sorted(periodos)


def _periodo_desde_configuracion(cfg: dict):
    try:
        anio = int(cfg.get("ANIO"))
    except (TypeError, ValueError):
        anio = None

    mes = _mes_numero(cfg.get("MES_NOMBRE"))
    if anio and mes:
        return f"{anio:04d}-{mes:02d}"

    mes_archivo = str(cfg.get("MES_ARCHIVO", ""))
    coincidencia = re.fullmatch(r"(\d{2})(\d{4})", mes_archivo)
    if coincidencia:
        mes, anio = map(int, coincidencia.groups())
        if 1 <= mes <= 12:
            return f"{anio:04d}-{mes:02d}"
    return None


def _asegurar_directorio():
    os.makedirs(DIR_HISTORICO, exist_ok=True)


@st.cache_data(show_spinner=False)
def cargar_historico() -> pd.DataFrame:
    """Lee el histórico consolidado desde Parquet usando DuckDB (cacheado)."""
    if not os.path.exists(PATH_PARQUET):
        return pd.DataFrame()
    con = duckdb.connect(database=":memory:")
    df = con.execute(f"SELECT * FROM read_parquet('{PATH_PARQUET}')").df()
    con.close()
    return df


def _persistir_historico(df_final: pd.DataFrame):
    _asegurar_directorio()
    path_tmp = PATH_PARQUET + ".tmp"
    if os.path.exists(path_tmp):
        os.remove(path_tmp)
    con = duckdb.connect(PATH_DUCKDB)
    try:
        con.register("df_final_view", df_final)
        con.execute("CREATE OR REPLACE TABLE historico_ttr AS SELECT * FROM df_final_view")
        con.execute(f"COPY historico_ttr TO '{path_tmp}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    finally:
        con.close()
    os.replace(path_tmp, PATH_PARQUET)
    cargar_historico.clear()


def _guardar_historico_atomico(df_nuevo: pd.DataFrame, periodo: str):
    """Reemplaza el período completo (si existía) y persiste en Parquet y DuckDB."""
    if os.path.exists(PATH_PARQUET):
        df_hist = cargar_historico()
        df_hist = df_hist[df_hist["periodo"] != periodo].copy()
        df_final = pd.concat([df_hist, df_nuevo], ignore_index=True)
    else:
        df_final = df_nuevo.copy()
    df_final = _filtrar_columnas_limpias(df_final, incluir_meta=True)
    _persistir_historico(df_final)


def _eliminar_periodo_historico(periodo: str) -> bool:
    df_hist = cargar_historico()
    if df_hist.empty or periodo not in df_hist["periodo"].astype(str).values:
        return False
    df_final = df_hist[df_hist["periodo"].astype(str) != periodo].copy()
    _persistir_historico(df_final)
    return True


def _vaciar_historico() -> bool:
    df_hist = cargar_historico()
    if df_hist.empty:
        return False
    _persistir_historico(df_hist.iloc[0:0].copy())
    return True


def _normalizar_dataframe(df_raw: pd.DataFrame, nombre_archivo: str, periodo: str):
    """Normaliza un DataFrame (desde memoria M3 o desde Excel) al esquema de columnas útiles + metadatos."""
    df = df_raw.copy()
    df.columns = [str(c).strip() for c in df.columns]
    periodos_detectados = _periodos_detectados_dataframe(df)

    for col in COLUMNAS_UTIL_ORDEN:
        if col not in df.columns:
            if col in COLS_ENTERO:
                df[col] = 0
            elif col in COLS_DECIMAL:
                df[col] = 0.0
            else:
                df[col] = ""

    filas_totales = len(df)
    columnas_
