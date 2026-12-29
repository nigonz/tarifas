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
    columnas_extra = [h for h in df.columns if h and h not in set(COLUMNAS_UTIL_ORDEN)]

    mask_valida = df["GRUPO_TARIFARIO"].notna() & (df["GRUPO_TARIFARIO"].astype(str).str.strip() != "")
    df = df.loc[mask_valida, COLUMNAS_UTIL_ORDEN].copy()
    filas_descartadas = filas_totales - len(df)

    for c in COLS_TEXTO:
        df[c] = df[c].astype(str).str.strip()
        df.loc[df[c].isin(["None", "nan", "NaN"]), c] = ""

    for c in COLS_ENTERO:
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0).astype("int64")

    for c in COLS_DECIMAL:
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0.0).astype("float64")

    df["periodo"] = periodo
    df["fecha_de_carga"] = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    df["nombre_de_archivo"] = nombre_archivo

    meta = {
        "filas_leidas": filas_totales,
        "filas_descartadas": filas_descartadas,
        "filas_validas": len(df),
        "cant_columnas_extra": len(columnas_extra),
        "periodos_detectados": periodos_detectados,
    }
    return df, meta


def _leer_base_streaming(file_bytes: bytes, nombre_archivo: str, periodo: str):
    """Lee la hoja 'Base' en modo streaming (read_only=True, data_only=True)."""
    wb = openpyxl.load_workbook(io.BytesIO(file_bytes), read_only=True, data_only=True)
    if "Base" not in wb.sheetnames:
        hojas = ", ".join(wb.sheetnames)
        wb.close()
        raise ValueError(f"El archivo no contiene una hoja llamada 'Base'. Hojas encontradas: {hojas}")

    ws = wb["Base"]
    filas_iter = ws.iter_rows(values_only=True)

    try:
        header_raw = next(filas_iter)
    except StopIteration:
        wb.close()
        raise ValueError("La hoja 'Base' está vacía.")

    headers = [str(h).strip() if h is not None else "" for h in header_raw]
    header_to_idx = {h: idx for idx, h in enumerate(headers) if h}
    periodo_cols = [
        (h, idx)
        for idx, h in enumerate(headers)
        if h and (
            _es_columna_periodo(h)
            or _nombre_columna_normalizado(h) in {"anio", "ano", "year", "mes", "month"}
        )
    ]

    columnas_conocidas = set(COLUMNAS_UTIL_ORDEN)
    columnas_extra = [h for h in headers if h and h not in columnas_conocidas]

    if "GRUPO_TARIFARIO" not in header_to_idx:
        wb.close()
        raise ValueError("Falta la columna obligatoria 'GRUPO_TARIFARIO' en la hoja 'Base'.")

    idx_grupo = header_to_idx["GRUPO_TARIFARIO"]
    cols_presentes = [c for c in COLUMNAS_UTIL_ORDEN if c in header_to_idx]
    indices_util = [header_to_idx[c] for c in cols_presentes]

    registros = []
    registros_periodo = []
    filas_totales_leidas = 0
    filas_descartadas = 0

    for row in filas_iter:
        filas_totales_leidas += 1
        if idx_grupo >= len(row) or row[idx_grupo] is None or str(row[idx_grupo]).strip() == "":
            filas_descartadas += 1
            continue
        registros.append(tuple(row[i] if i < len(row) else None for i in indices_util))
        registros_periodo.append(tuple(row[i] if i < len(row) else None for _, i in periodo_cols))

    wb.close()

    df = pd.DataFrame(registros, columns=cols_presentes)
    df, meta_norm = _normalizar_dataframe(df, nombre_archivo, periodo)
    meta_norm["filas_leidas"] = filas_totales_leidas
    meta_norm["filas_descartadas"] = filas_descartadas
    meta_norm["cant_columnas_extra"] = len(columnas_extra)
    df_periodo = pd.DataFrame(registros_periodo, columns=[h for h, _ in periodo_cols])
    meta_norm["periodos_detectados"] = _periodos_detectados_dataframe(df_periodo)
    return df, meta_norm


def render():
    st.subheader("5. Carga Mensual al Histórico (Streaming + DuckDB/Parquet)")

    st.caption(
        "Cargá el macheo mensual TTR directo desde la memoria del **Módulo 3** o subiendo el Excel (hoja `Base`). "
        "El sistema descarta las filas de totales y las ~130 columnas auxiliares/one-hot, y guarda solo las columnas útiles + metadatos."
    )

    origen = st.radio(
        "Origen de los datos:",
        [
            "Subir Excel de macheo mensual (hoja 'Base')",
            "Tomar directo del Módulo 3 en memoria (sin volver a subir)",
        ],
        horizontal=True,
        key="m5_origen",
    )

    es_memoria = "Módulo 3" in origen
    cfg = st.session_state.get("cfg", {})
    df_m3 = st.session_state.get("df_ttr_depurado")
    if df_m3 is None:
        df_m3 = st.session_state.get("df_ttr_procesado")

    periodo_cfg = _periodo_desde_configuracion(cfg) if es_memoria else None
    periodos_m3 = set(_periodos_detectados_dataframe(df_m3)) if es_memoria and df_m3 is not None else set()
    if periodo_cfg:
        periodos_m3.add(periodo_cfg)
    periodo_sugerido = periodo_cfg or (next(iter(periodos_m3)) if len(periodos_m3) == 1 else "")

    origen_anterior = st.session_state.get("m5_origen_anterior")
    if origen_anterior != origen:
        st.session_state["m5_periodo"] = ""
        st.session_state["m5_df_preview"] = None
        st.session_state["m5_meta_preview"] = None
        st.session_state["m5_periodo_preview"] = None
        st.session_state["m5_archivo_preview_id"] = None
        st.session_state["m5_origen_anterior"] = origen
        st.session_state["m5_periodo_sugerido"] = ""
    if es_memoria and periodo_sugerido:
        periodo_anterior_sugerido = st.session_state.get("m5_periodo_sugerido", "")
        if not st.session_state.get("m5_periodo") or st.session_state.get("m5_periodo") == periodo_anterior_sugerido:
            st.session_state["m5_periodo"] = periodo_sugerido
        st.session_state["m5_periodo_sugerido"] = periodo_sugerido

    c1, c2 = st.columns([1, 2])
    with c1:
        periodo = st.text_input(
            "Período (AAAA-MM)",
            help="Ingresá un período válido, por ejemplo 2026-10.",
            key="m5_periodo",
        ).strip()

    periodo_valido = _periodo_valido(periodo)
    if not periodo:
        st.info("Ingresá el período `AAAA-MM` para habilitar la validación y el guardado.")
    elif not periodo_valido:
        st.warning("⚠️ El período debe tener formato `AAAA-MM` (ejemplo: `2026-10`).")

    m3_coherente = len(periodos_m3) <= 1 and (not periodos_m3 or periodo in periodos_m3)
    if es_memoria and periodo_sugerido:
        st.caption(f"Período sugerido según la configuración/datos del Módulo 3: **{periodo_sugerido}**.")
    if es_memoria and len(periodos_m3) > 1:
        st.error(f"El Módulo 3 y la configuración activa indican períodos distintos: {', '.join(sorted(periodos_m3))}. Corregí la configuración o los datos antes de validar.")
    elif es_memoria and periodos_m3 and periodo and periodo not in periodos_m3:
        periodo_detectado = next(iter(periodos_m3))
        st.error(f"El Módulo 3 corresponde a {periodo_detectado}, pero estás intentando validarlo como {periodo}.")

    if not es_memoria:
        with c2:
            archivo = st.file_uploader(
                "📄 Excel de macheo mensual (hoja 'Base')",
                type=["xlsx"],
                key="m5_uploader",
            )
        if archivo is not None:
            if st.button(
                "🔍 Leer y Validar Archivo (Sin Guardar Todavía)",
                type="primary",
                width="stretch",
                disabled=not periodo_valido,
            ):
                st.session_state["m5_df_preview"] = None
                st.session_state["m5_meta_preview"] = None
                st.session_state["m5_periodo_preview"] = None
                st.session_state["m5_archivo_preview_id"] = None
                try:
                    with st.spinner(f"Leyendo hoja 'Base' en streaming para {periodo}..."):
                        df_prev, meta = _leer_base_streaming(archivo.getvalue(), archivo.name, periodo)
                    periodos_archivo = meta.get("periodos_detectados", [])
                    if len(periodos_archivo) > 1:
                        st.error(f"El archivo contiene más de un período ({', '.join(periodos_archivo)}); no se puede validar como un único período.")
                    elif periodos_archivo and periodo != periodos_archivo[0]:
                        st.error(f"El archivo corresponde a {periodos_archivo[0]} pero estás intentando guardarlo como {periodo}.")
                    else:
                        st.session_state["m5_df_preview"] = df_prev
                        st.session_state["m5_meta_preview"] = meta
                        st.session_state["m5_periodo_preview"] = periodo
                        st.session_state["m5_origen_preview"] = origen
                        st.session_state["m5_archivo_preview_id"] = (archivo.name, archivo.size)
                except Exception as e:
                    st.error(f"❌ Error al leer el archivo: {e}")
    else:
        with c2:
            if df_m3 is None:
                st.info("⚠️ Todavía no ejecutaste el **Módulo 3 (Matcheo TTR & Web)** en esta sesión.")
            else:
                st.success(f"✅ Macheo disponible en memoria ({fmt_int(len(df_m3))} filas).")
        if df_m3 is not None:
            if st.button(
                "🔍 Validar Macheo del Módulo 3 (Sin Guardar Todavía)",
                type="primary",
                width="stretch",
                disabled=not periodo_valido or not m3_coherente,
            ):
                try:
                    with st.spinner(f"Normalizando macheo en memoria para {periodo}..."):
                        nombre_ref = f"M3_memoria_{cfg.get('MES_ARCHIVO', periodo)}.xlsx"
                        df_prev, meta = _normalizar_dataframe(df_m3, nombre_ref, periodo)
                        st.session_state["m5_df_preview"] = df_prev
                        st.session_state["m5_meta_preview"] = meta
                        st.session_state["m5_periodo_preview"] = periodo
                        st.session_state["m5_origen_preview"] = origen
                        st.session_state["m5_archivo_preview_id"] = None
                except Exception as e:
                    st.error(f"❌ Error al normalizar el macheo de M3: {e}")

    vista_previa_coincide = (
        st.session_state.get("m5_df_preview") is not None
        and st.session_state.get("m5_periodo_preview") == periodo
        and st.session_state.get("m5_origen_preview") == origen
    )
    if not es_memoria:
        vista_previa_coincide = (
            vista_previa_coincide
            and archivo is not None
            and st.session_state.get("m5_archivo_preview_id") == (archivo.name, archivo.size)
        )

    if vista_previa_coincide:
        df_p = st.session_state["m5_df_preview"]
        meta = st.session_state["m5_meta_preview"]

        st.divider()
        st.markdown(f"#### 🛡️ Validación Previa — Período `{periodo}`")

        k1, k2, k3 = st.columns(3)
        k1.metric("Registros válidos", fmt_int(meta["filas_validas"]), delta=f"-{meta['filas_descartadas']} filas descartadas", delta_color="off")
        k2.metric("Usos Totales", fmt_int(df_p["USOS"].sum()))
        k3.metric("Recaudación TRSUBE", fmt_pesos(df_p["Recaudacion_TRSUBE"].sum()))

        res_g = (
            df_p.groupby("GRUPO_TARIFARIO", as_index=False)
            .agg(
                Registros=("USOS", "count"),
                Usos=("USOS", "sum"),
                Rec_TRSUBE=("Recaudacion_TRSUBE", "sum"),
            )
            .sort_values("Usos", ascending=False)
        )
        res_g_fmt = pd.DataFrame({
            "Grupo": res_g["GRUPO_TARIFARIO"],
            "Registros": res_g["Registros"].map(fmt_int),
            "Usos": res_g["Usos"].map(fmt_int),
            "Recaudación TRSUBE": res_g["Rec_TRSUBE"].map(fmt_pesos),
        })
        st.dataframe(res_g_fmt, width="stretch", hide_index=True)

        df_hist = cargar_historico()
        periodo_existe = (not df_hist.empty) and (periodo in df_hist["periodo"].values)

        if not df_hist.empty:
            grupos_nuevos = set(df_p["GRUPO_TARIFARIO"].unique()) - set(df_hist["GRUPO_TARIFARIO"].unique())
            if grupos_nuevos:
                st.warning(f"⚠️ Se detectaron nuevos valores en `GRUPO_TARIFARIO`: {', '.join(sorted(grupos_nuevos))}")

        habilitar_guardado = True
        if periodo_existe:
            info_existente = df_hist[df_hist["periodo"] == periodo]
            fecha_ant = info_existente["fecha_de_carga"].iloc[0]
            st.warning(
                f"⚠️ El período **{periodo}** ya existe en el histórico "
                f"({fmt_int(len(info_existente))} registros cargados el `{fecha_ant}`)."
            )
            habilitar_guardado = st.checkbox(
                f"Sí, confirmo reemplazar completamente el período {periodo} sin duplicar.",
                value=False,
                key=f"m5_confirm_replace_{periodo}",
            )

        periodos_preview = meta.get("periodos_detectados", [])
        periodo_preview_coherente = len(periodos_preview) <= 1 and (
            not periodos_preview or periodo == periodos_preview[0]
        )
        if len(periodos_preview) > 1:
            st.error(f"El conjunto contiene más de un período ({', '.join(periodos_preview)}); no se puede guardar como un único período.")
        elif periodos_preview and periodo != periodos_preview[0]:
            st.error(f"El archivo corresponde a {periodos_preview[0]} pero estás intentando guardarlo como {periodo}.")

        if st.button(
            f"✅ Confirmar y Guardar {periodo} en el Histórico",
            type="primary",
            disabled=not habilitar_guardado or not periodo_valido or not periodo_preview_coherente,
            width="stretch",
        ):
            try:
                _guardar_historico_atomico(df_p, periodo)
                st.session_state.pop("m5_excel_historico", None)
                st.success(f"🎉 Período `{periodo}` guardado correctamente en DuckDB y Parquet.")
                st.session_state["m5_df_preview"] = None
                gc.collect()
            except Exception as e:
                st.error(f"❌ Error al guardar en el histórico: {e}")

    # Resumen del histórico actual, restauración y descargas
    st.divider()
    st.markdown("#### 🗄️ Períodos Cargados en el Histórico")

      # --- SUBIR / RESTAURAR Y FUSIONAR HISTORICO (.parquet o .xlsx) ---
    with st.expander("📤 Restaurar / Fusionar Histórico (.parquet o .xlsx)", expanded=False):
        st.caption(
            "Si se reinició Streamlit Cloud o querés recuperar meses anteriores guardados en tu PC, "
            "subí tu `historico_ttr.parquet` o un **Excel depurado limpio** (`.xlsx`): "
            "se fusiona con los períodos actuales sin duplicar meses."
        )
        up_hist = st.file_uploader(
            "Subir historico_ttr.parquet o Excel depurado (.xlsx)",
            type=["parquet", "xlsx"],
            key="m5_up_historico_file",
        )
        if up_hist is not None:
            es_excel_hist = up_hist.name.lower().endswith(".xlsx")
            periodo_excel_manual = ""

            if es_excel_hist:
                periodo_excel_manual = st.text_input(
                    "Período del Excel (AAAA-MM) — opcional si ya tiene columna `periodo`",
                    placeholder="Ej.: 2026-10",
                    key="m5_periodo_excel_restore",
                ).strip()

            if st.button("🔄 Fusionar con el histórico actual", key="m5_btn_merge_hist", width="stretch"):
                try:
                    if es_excel_hist:
                        with st.spinner("Leyendo Excel depurado para restaurar..."):
                            # Lee la primera hoja disponible (o Historico_TTR / Base si existe)
                            xls_meta = pd.ExcelFile(up_hist)
                            hoja_target = (
                                "Historico_TTR"
                                if "Historico_TTR" in xls_meta.sheet_names
                                else ("Base" if "Base" in xls_meta.sheet_names else xls_meta.sheet_names[0])
                            )
                            df_subido = pd.read_excel(xls_meta, sheet_name=hoja_target)
                            df_subido.columns = [str(c).strip() for c in df_subido.columns]

                        if "periodo" not in df_subido.columns:
                            periodos_det = _periodos_detectados_dataframe(df_subido)
                            if periodo_excel_manual and _periodo_valido(periodo_excel_manual):
                                df_subido, _ = _normalizar_dataframe(
                                    df_subido, up_hist.name, periodo_excel_manual
                                )
                            elif len(periodos_det) == 1:
                                df_subido, _ = _normalizar_dataframe(
                                    df_subido, up_hist.name, periodos_det[0]
                                )
                            else:
                                st.error(
                                    "❌ El Excel no tiene columna `periodo` ni se pudo detectar uno único. "
                                    "Completá el campo **Período (AAAA-MM)** arriba."
                                )
                                st.stop()
                        else:
                            # Si ya trae columna periodo, asegura metadatos mínimos si faltan
                            if "fecha_de_carga" not in df_subido.columns:
                                df_subido["fecha_de_carga"] = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                            if "nombre_de_archivo" not in df_subido.columns:
                                df_subido["nombre_de_archivo"] = up_hist.name
                    else:
                        df_subido = pd.read_parquet(up_hist)

                    if "periodo" not in df_subido.columns:
                        st.error("❌ El archivo subido no tiene la columna `periodo`.")
                    else:
                        df_subido["periodo"] = df_subido["periodo"].astype(str).str.strip()
                        df_local = cargar_historico()

                        if not df_local.empty and "periodo" in df_local.columns:
                            df_local["periodo"] = df_local["periodo"].astype(str).str.strip()
                            periodos_local = set(df_local["periodo"].unique())
                            df_solo_backup = df_subido[~df_subido["periodo"].isin(periodos_local)].copy()
                            df_merged = pd.concat([df_solo_backup, df_local], ignore_index=True)
                        else:
                            df_merged = df_subido.copy()

                        df_merged = _filtrar_columnas_limpias(df_merged, incluir_meta=True)
                        _persistir_historico(df_merged)
                        st.session_state.pop("m5_excel_historico", None)

                        periodos_finales = sorted(df_merged["periodo"].unique().tolist())
                        st.success(
                            f"✅ Histórico fusionado: **{fmt_int(len(df_merged))}** filas | "
                            f"Períodos ({len(periodos_finales)}): {', '.join(periodos_finales)}"
                        )
                        gc.collect()
                        st.rerun()
                except Exception as e:
                    st.error(f"❌ Error al leer o fusionar el archivo: {e}")

    df_h = cargar_historico()
    if df_h.empty:
        st.info("Todavía no hay períodos cargados en el histórico. Subí el primer Excel, cargalo directo desde el Módulo 3 o restaurá un `.parquet` arriba.")
    else:
        res_h = (
            df_h.groupby(["periodo", "fecha_de_carga", "nombre_de_archivo"], as_index=False)
            .agg(
                Registros=("USOS", "count"),
                Usos=("USOS", "sum"),
                Rec_TRSUBE=("Recaudacion_TRSUBE", "sum"),
            )
            .sort_values("periodo", ascending=False)
        )
        res_h_fmt = pd.DataFrame({
            "Período": res_h["periodo"],
            "Registros": res_h["Registros"].map(fmt_int),
            "Usos": res_h["Usos"].map(fmt_int),
            "Recaudación TRSUBE": res_h["Rec_TRSUBE"].map(fmt_pesos),
            "Archivo": res_h["nombre_de_archivo"],
            "Fecha de Carga": res_h["fecha_de_carga"],
        })
        st.dataframe(res_h_fmt, width="stretch", hide_index=True)

        st.markdown("#### 📥 Descargas del Histórico")
        d1, d2 = st.columns(2)
        with d1:
            df_h_parquet = _filtrar_columnas_limpias(df_h, incluir_meta=True)
            st.download_button(
                label="⬇️ Descargar historico_ttr.parquet",
                data=_df_a_parquet_bytes(df_h_parquet),
                file_name="historico_ttr.parquet",
                mime="application/octet-stream",
                width="stretch",
            )
        with d2:
            if os.path.exists(PATH_DUCKDB):
                with open(PATH_DUCKDB, "rb") as f_db:
                    duck_bytes = f_db.read()
                st.download_button(
                    label="⬇️ Descargar ttr_aria.duckdb",
                    data=duck_bytes,
                    file_name="ttr_aria.duckdb",
                    mime="application/octet-stream",
                    width="stretch",
                )

        # Conversión bajo demanda Parquet/Histórico -> Excel liviano (limpio, sin OHE)
        with st.expander("🧾 Convertir Histórico a Excel (.xlsx) — Bajo demanda (Limpio sin OHE)"):
            st.caption(
                "Para evitar caídas de memoria en Streamlit Cloud, el Excel se genera únicamente "
                "cuando hacés clic en el botón (usando xlsxwriter en modo constant_memory) y solo "
                "con las columnas útiles de negocio."
            )
            if st.button("⚙️ Generar Excel histórico limpio (.xlsx)", key="btn_gen_xls_m5", width="stretch"):
                with st.spinner("Generando Excel liviano limpio del histórico..."):
                    df_h_excel = _filtrar_columnas_limpias(df_h, incluir_meta=False)
                    st.session_state["m5_excel_historico"] = _df_a_excel_bytes_liviano(
                        df_h_excel, sheet_name="Historico_TTR"
                    )
                    gc.collect()

            if st.session_state.get("m5_excel_historico") is not None:
                st.download_button(
                    label="⬇️ Descargar historico_ttr_limpio.xlsx",
                    data=st.session_state["m5_excel_historico"],
                    file_name="historico_ttr_limpio.xlsx",
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    width="stretch",
                )

    st.divider()
    with st.expander(
        "Administración del Histórico (Eliminar / Vaciar)",
        expanded=bool(st.session_state.get("m5_admin_notice")),
    ):
        aviso_admin = st.session_state.pop("m5_admin_notice", None)
        if aviso_admin:
            st.success(aviso_admin)

        if df_h.empty:
            st.info("No hay períodos en el histórico para eliminar.")
        else:
            periodos_existentes = sorted(df_h["periodo"].dropna().astype(str).unique().tolist(), reverse=True)
            st.markdown("**Eliminar un período específico**")
            periodo_eliminar = st.selectbox(
                "Período del histórico",
                periodos_existentes,
                key="m5_periodo_eliminar",
            )
            version_admin = st.session_state.get("m5_admin_version", 0)
            confirmar_periodo = st.checkbox(
                f"Confirmo eliminar únicamente el período {periodo_eliminar}.",
                key=f"m5_confirmar_eliminar_{version_admin}_{periodo_eliminar}",
            )
            if st.button(
                "Eliminar período seleccionado",
                disabled=not confirmar_periodo,
                key="m5_eliminar_periodo",
            ):
                try:
                    if _eliminar_periodo_historico(periodo_eliminar):
                        st.session_state.pop("m5_excel_historico", None)
                        st.session_state["m5_admin_notice"] = f"Se eliminó el período {periodo_eliminar} del histórico."
                        st.session_state["m5_admin_version"] = version_admin + 1
                        st.rerun()
                    else:
                        st.warning(f"El período {periodo_eliminar} ya no existe en el histórico.")
                except Exception as e:
                    st.error(f"❌ Error al eliminar el período: {e}")

            st.markdown("**Vaciar la base histórica completa**")
            confirmar_vaciado = st.checkbox(
                "Confirmo que deseo eliminar todos los períodos del histórico.",
                key=f"m5_confirmar_vaciado_{version_admin}",
            )
            if st.button(
                "Limpiar todo el histórico",
                disabled=not confirmar_vaciado,
                key="m5_vaciar_historico",
            ):
                try:
                    if _vaciar_historico():
                        st.session_state.pop("m5_excel_historico", None)
                        st.session_state["m5_admin_notice"] = "Se vació completamente el histórico."
                        st.session_state["m5_admin_version"] = version_admin + 1
                        st.rerun()
                    else:
                        st.info("El histórico ya estaba vacío.")
                except Exception as e:
                    st.error(f"❌ Error al vaciar el histórico: {e}")
