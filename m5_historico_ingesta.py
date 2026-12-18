import datetime
import io
import os
import duckdb
import openpyxl
import pandas as pd
import streamlit as st

DIR_HISTORICO = "data_historico"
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
    "TARIFA BASE ITG TRSUBE_FINAL",
    "TARIFA BASE ITG TRSUBE_FINAL_NL",
    "Recaudacion_TRSUBE",
    "Recaudacion_TRSUBE_NL",
    "CONCAT_MACHEO2",
    "CONCAT_MACHEO3",
]

COLS_OPCIONALES = ["CONCAT_MACHEO3"]

COLS_TEXTO = [
    "LINEA_SILAS_DNGFF",
    "ID_LINEA",
    "RAMAL",
    "PROVINCIA",
    "MUNICIPIO",
    "GRUPO_TARIFARIO",
    "DOMINIO",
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
    "TARIFA BASE ITG TRSUBE_FINAL_NL",
    "Recaudacion_TRSUBE",
    "Recaudacion_TRSUBE_NL",
]

fmt_int = lambda x: f"{x:,.0f}".replace(",", ".")
fmt_millones = lambda x: f"$ {x / 1e6:,.1f} M".replace(",", "X").replace(".", ",").replace("X", ".")


def _asegurar_directorio():
    os.makedirs(DIR_HISTORICO, exist_ok=True)


def cargar_historico() -> pd.DataFrame:
    """Lee el histórico consolidado desde Parquet usando DuckDB."""
    if not os.path.exists(PATH_PARQUET):
        return pd.DataFrame()
    con = duckdb.connect(database=":memory:")
    df = con.execute(f"SELECT * FROM read_parquet('{PATH_PARQUET}')").df()
    con.close()
    return df


def _guardar_historico_atomico(df_nuevo: pd.DataFrame, periodo: str):
    """Reemplaza el período completo (si existía) y persiste en Parquet y DuckDB."""
    _asegurar_directorio()
    if os.path.exists(PATH_PARQUET):
        df_hist = cargar_historico()
        df_hist = df_hist[df_hist["periodo"] != periodo].copy()
        df_final = pd.concat([df_hist, df_nuevo], ignore_index=True)
    else:
        df_final = df_nuevo.copy()

    # Persistencia en Parquet + DuckDB local usando archivo temporal para evitar corrupción
    path_tmp = PATH_PARQUET + ".tmp"
    con = duckdb.connect(PATH_DUCKDB)
    con.register("df_final_view", df_final)
    con.execute("CREATE OR REPLACE TABLE historico_ttr AS SELECT * FROM df_final_view")
    con.execute(f"COPY historico_ttr TO '{path_tmp}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.close()
    os.replace(path_tmp, PATH_PARQUET)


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

    faltantes = [c for c in COLUMNAS_UTIL_ORDEN if c not in header_to_idx and c not in COLS_OPCIONALES]
    if faltantes:
        wb.close()
        raise ValueError(f"Faltan columnas obligatorias en la hoja 'Base': {', '.join(faltantes)}")

    # Detectar columnas nuevas no contempladas en el diseño
    columnas_conocidas = set(COLUMNAS_UTIL_ORDEN)
    columnas_extra = [h for h in headers if h and h not in columnas_conocidas]

    idx_grupo = header_to_idx["GRUPO_TARIFARIO"]
    columnas_util = [c for c in COLUMNAS_UTIL_ORDEN if c in header_to_idx]
    indices_util = [header_to_idx[c] for c in columnas_util]

    registros = []
    filas_totales_leidas = 0
    filas_descartadas = 0

    for row in filas_iter:
        filas_totales_leidas += 1
        if idx_grupo >= len(row) or row[idx_grupo] is None or str(row[idx_grupo]).strip() == "":
            filas_descartadas += 1
            continue
        registros.append(tuple(row[i] if i < len(row) else None for i in indices_util))

    wb.close()

    df = pd.DataFrame(registros, columns=columnas_util)

    # Tipado estricto sin redondear decimales
    for c in [c for c in COLS_TEXTO if c in df.columns]:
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
        "filas_leidas": filas_totales_leidas,
        "filas_descartadas": filas_descartadas,
        "filas_validas": len(df),
        "cant_columnas_extra": len(columnas_extra),
    }
    return df, meta


def render():
    st.subheader("5. Base Matcheo TTR — Carga Mensual (Streaming + DuckDB/Parquet)")

    st.caption(
        "Cargá el macheo mensual TTR directo desde la memoria del **Módulo 3** o subiendo el Excel (hoja `Base`). "
        "El sistema descarta las filas de totales y las ~130 columnas auxiliares/one-hot, y guarda solo las columnas útiles + metadatos."
    )

    c1, c2 = st.columns([1, 2])
    with c1:
        periodo = st.text_input(
            "Período (AAAA-MM)",
            value=datetime.date.today().strftime("%Y-%m"),
            help="Ejemplo: 2026-09 para septiembre de 2026.",
            key="m5_periodo",
        ).strip()
    with c2:
        archivo = st.file_uploader(
            "📄 Excel de macheo mensual (hoja 'Base')",
            type=["xlsx"],
            key="m5_uploader",
        )

    periodo_valido = len(periodo) == 7 and periodo[4] == "-" and periodo[:4].isdigit() and periodo[5:].isdigit()
    if periodo and not periodo_valido:
        st.warning("⚠️ El período debe tener formato `AAAA-MM` (ejemplo: `2026-09`).")

    if archivo is not None and periodo_valido:
        if st.button("🔍 Leer y Validar Archivo (Sin Guardar Todavía)", type="primary", use_container_width=True):
            try:
                with st.spinner(f"Leyendo hoja 'Base' en streaming para {periodo}..."):
                    df_prev, meta = _leer_base_streaming(archivo.getvalue(), archivo.name, periodo)
                    st.session_state["m5_df_preview"] = df_prev
                    st.session_state["m5_meta_preview"] = meta
                    st.session_state["m5_periodo_preview"] = periodo
            except Exception as e:
                st.error(f"❌ Error al leer el archivo: {e}")

    # Pantalla de validación previa
    if st.session_state.get("m5_df_preview") is not None and st.session_state.get("m5_periodo_preview") == periodo:
        df_p = st.session_state["m5_df_preview"]
        meta = st.session_state["m5_meta_preview"]

        st.divider()
        st.markdown(f"#### 🛡️ Validación Previa — Período `{periodo}`")

        k1, k2, k3, k4 = st.columns(4)
        k1.metric("Registros válidos", fmt_int(meta["filas_validas"]), delta=f"-{meta['filas_descartadas']} filas descartadas", delta_color="off")
        k2.metric("Usos Totales", fmt_int(df_p["USOS"].sum()))
        k3.metric("Recaudación TRSUBE", fmt_millones(df_p["Recaudacion_TRSUBE"].sum()))
        k4.metric("Recaudación TRSUBE_NL", fmt_millones(df_p["Recaudacion_TRSUBE_NL"].sum()))

        res_g = (
            df_p.groupby("GRUPO_TARIFARIO", as_index=False)
            .agg(
                Registros=("USOS", "count"),
                Usos=("USOS", "sum"),
                Rec_TRSUBE=("Recaudacion_TRSUBE", "sum"),
                Rec_TRSUBE_NL=("Recaudacion_TRSUBE_NL", "sum"),
            )
            .sort_values("Usos", ascending=False)
        )
        res_g["Diferencia"] = res_g["Rec_TRSUBE"] - res_g["Rec_TRSUBE_NL"]
        res_g_fmt = pd.DataFrame({
            "Grupo": res_g["GRUPO_TARIFARIO"],
            "Registros": res_g["Registros"].map(fmt_int),
            "Usos": res_g["Usos"].map(fmt_int),
            "Recaudación TRSUBE": res_g["Rec_TRSUBE"].map(fmt_millones),
            "Recaudación TRSUBE_NL": res_g["Rec_TRSUBE_NL"].map(fmt_millones),
            "Diferencia": res_g["Diferencia"].map(fmt_millones),
        })
        st.dataframe(res_g_fmt, use_container_width=True, hide_index=True)

        # Alerta si hay categorías nuevas respecto de la base previa
        df_hist = cargar_historico()
        periodo_existe = (not df_hist.empty) and (periodo in df_hist["periodo"].values)

        if not df_hist.empty:
            grupos_nuevos = set(df_p["GRUPO_TARIFARIO"].unique()) - set(df_hist["GRUPO_TARIFARIO"].unique())
            if grupos_nuevos:
                st.warning(f"⚠️ Se detectaron nuevos valores en `GRUPO_TARIFARIO`: {', '.join(sorted(grupos_nuevos))}")

        # Protección contra duplicados
        habilitar_guardado = True
        if periodo_existe:
            info_existente = df_hist[df_hist["periodo"] == periodo]
            fecha_ant = info_existente["fecha_de_carga"].iloc[0]
            st.warning(
                f"⚠️ El período **{periodo}** ya existe en la **Base Matcheo TTR** "
                f"({fmt_int(len(info_existente))} registros cargados el `{fecha_ant}`)."
            )
            habilitar_guardado = st.checkbox(
                f"Sí, confirmo reemplazar completamente el período {periodo} sin duplicar.",
                value=False,
                key="m5_confirm_replace",
            )

        if st.button(
            f"✅ Confirmar y Guardar {periodo} en Base Matcheo TTR",
            type="primary",
            disabled=not habilitar_guardado,
            width="stretch",
        ):
            try:
                _guardar_historico_atomico(df_p, periodo)
                st.success(f"🎉 Período `{periodo}` guardado correctamente en la Base Matcheo TTR.")
                st.session_state["m5_df_preview"] = None
            except Exception as e:
                st.error(f"❌ Error al guardar en la Base Matcheo TTR: {e}")

    # Resumen de la base actual
    st.divider()
    st.markdown("#### 🗄️ Períodos Cargados — Base Matcheo TTR")
    df_h = cargar_historico()
    if df_h.empty:
        st.info("Todavía no hay períodos cargados en la Base Matcheo TTR. Subí el primer Excel o cargalo directo desde el Módulo 3.")
    else:
        res_h = (
            df_h.groupby(["periodo", "fecha_de_carga", "nombre_de_archivo"], as_index=False)
            .agg(
                Registros=("USOS", "count"),
                Usos=("USOS", "sum"),
                Rec_TRSUBE=("Recaudacion_TRSUBE", "sum"),
                Rec_TRSUBE_NL=("Recaudacion_TRSUBE_NL", "sum"),
            )
            .sort_values("periodo", ascending=False)
        )
        res_h_fmt = pd.DataFrame({
            "Período": res_h["periodo"],
            "Registros": res_h["Registros"].map(fmt_int),
            "Usos": res_h["Usos"].map(fmt_int),
            "Recaudación TRSUBE": res_h["Rec_TRSUBE"].map(fmt_millones),
            "Recaudación TRSUBE_NL": res_h["Rec_TRSUBE_NL"].map(fmt_millones),
            "Archivo": res_h["nombre_de_archivo"],
            "Fecha de Carga": res_h["fecha_de_carga"],
        })
        st.dataframe(res_h_fmt, use_container_width=True, hide_index=True)
