import gc
import io
import os
import tempfile
import duckdb
import numpy as np
import pandas as pd
import streamlit as st
import io
import zipfile
import json

CONTRATOS_ATS = [621]
CONTRATOS_ESTUDIANTILES = [830, 831, 832, 833]
ENERGIA_DEFECTO = 3
GRUPOS_AMBA = ["DF", "SGI", "SGII", "SGIKM", "UMA1", "UMA2", "UPA", "UPAKM"]
GRUPO_INP = "INP"
SIN_DATO = "S/D"

fmt_int = lambda x: f"{x:,.0f}".replace(",", ".")
fmt_ars = lambda x: f"$ {x:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _leer_hoja_flexible(archivo, nombres_preferidos, fallback_primera=False):
    xls = pd.ExcelFile(archivo, engine="openpyxl")
    mapa = {s.strip().lower().replace(" ", ""): s for s in xls.sheet_names}
    for n in nombres_preferidos:
        clave = n.strip().lower().replace(" ", "")
        if clave in mapa:
            return pd.read_excel(xls, sheet_name=mapa[clave])
    if fallback_primera and len(xls.sheet_names) > 0:
        return pd.read_excel(xls, sheet_name=xls.sheet_names[0])
    raise ValueError(f"No se encontró {nombres_preferidos} en '{archivo.name}'. Hojas: {xls.sheet_names}")

def _ejecutar_preproceso_madre(f_dggi_raw, f_nom_univ, f_nom_ramal, f_parque, cfg):
    iva = float(cfg["IVA"])
    nombre_raw = f_dggi_raw.name.lower()

    # Archivos temporales para que DuckDB trabaje directo en disco (evita picos de RAM)
    tmp_dir = tempfile.mkdtemp(prefix="ttr_m2_")
    ruta_db = os.path.join(tmp_dir, "m2.duckdb")
    ruta_raw = None
    con = None

    try:
        # 1. Guardar crudo en disco (sin duplicarlo en Pandas si es .parquet o .csv)
        if nombre_raw.endswith(".parquet"):
            ruta_raw = os.path.join(tmp_dir, "raw.parquet")
            with open(ruta_raw, "wb") as f:
                f.write(f_dggi_raw.getbuffer())
            sql_fuente = f"SELECT * FROM read_parquet('{ruta_raw}')"
        elif nombre_raw.endswith(".csv"):
            ruta_raw = os.path.join(tmp_dir, "raw.csv")
            with open(ruta_raw, "wb") as f:
                f.write(f_dggi_raw.getbuffer())
            sql_fuente = (
                f"SELECT * FROM read_csv_auto('{ruta_raw}', "
                f"delim=';', encoding='latin1', ignore_errors=true)"
            )
        elif nombre_raw.endswith(".zip"):
            df_tmp = pd.read_csv(f_dggi_raw, compression="zip", encoding="ISO-8859-1", delimiter=";", low_memory=False)
            ruta_raw = os.path.join(tmp_dir, "raw.parquet")
            df_tmp.to_parquet(ruta_raw, engine="pyarrow", index=False)
            del df_tmp
            gc.collect()
            sql_fuente = f"SELECT * FROM read_parquet('{ruta_raw}')"
        else:
            df_tmp = pd.read_excel(f_dggi_raw, engine="openpyxl")
            ruta_raw = os.path.join(tmp_dir, "raw.parquet")
            df_tmp.to_parquet(ruta_raw, engine="pyarrow", index=False)
            del df_tmp
            gc.collect()
            sql_fuente = f"SELECT * FROM read_parquet('{ruta_raw}')"

        # 2. Leer y normalizar nomencladores (son chicos)
        nom_lineas_raw = _leer_hoja_flexible(f_nom_univ, ["Nomenclador_Interior"], fallback_primera=True)
        nom_ramal_raw = _leer_hoja_flexible(f_nom_ramal, ["NOMENCLADOR TS"], fallback_primera=True)
        pme_raw = _leer_hoja_flexible(f_parque, ["Nomenclador_PM_E"])
        tipo_energia_raw = _leer_hoja_flexible(f_parque, ["Tipo_Energia"])

        nom_lineas = nom_lineas_raw[[
            "ID_LINEA", "GT", "SILAS - AMBA", "ID_EMPRESA", "Razon social",
            "Jurisdiccion", "Provincia", "Localidad", "Departamento"
        ]].copy().rename(columns={
            "GT": "GRUPO_TARIFARIO",
            "SILAS - AMBA": "LINEA_SILAS_DNGFF",
            "ID_EMPRESA": "ID_EMPRESA_NOM",
            "Razon social": "RAZON_SOCIAL",
            "Jurisdiccion": "JURISDICCION",
            "Provincia": "PROVINCIA",
            "Localidad": "MUNICIPIO",
            "Departamento": "DEPARTAMENTO",
        })
        nom_lineas["ID_LINEA"] = pd.to_numeric(nom_lineas["ID_LINEA"], errors="coerce").astype("Int64")
        nom_lineas["ID_EMPRESA_NOM"] = pd.to_numeric(nom_lineas["ID_EMPRESA_NOM"], errors="coerce").astype("Int64")
        for c in ["GRUPO_TARIFARIO", "LINEA_SILAS_DNGFF", "RAZON_SOCIAL",
                  "JURISDICCION", "PROVINCIA", "MUNICIPIO", "DEPARTAMENTO"]:
            nom_lineas[c] = nom_lineas[c].astype("string").str.strip()
        nom_lineas = nom_lineas.dropna(subset=["ID_LINEA"]).drop_duplicates(subset=["ID_LINEA"])
        del nom_lineas_raw

        nom_ramal = nom_ramal_raw[["IdRamalNS", "TIPO DE SERVICIO FINAL"]].copy().rename(
            columns={"IdRamalNS": "RAMAL", "TIPO DE SERVICIO FINAL": "TIPO_SERVICIO"}
        )
        nom_ramal["RAMAL"] = pd.to_numeric(nom_ramal["RAMAL"], errors="coerce").astype("Int64")
        nom_ramal["TIPO_SERVICIO"] = nom_ramal["TIPO_SERVICIO"].astype("string").str.strip().str.upper()
        nom_ramal = nom_ramal.dropna(subset=["RAMAL"]).drop_duplicates(subset="RAMAL")

        pme = pme_raw[["DOMINIO", "ENERGIA"]].copy()
        pme["DOMINIO"] = pme["DOMINIO"].astype("string").str.strip().str.upper()
        pme["ENERGIA"] = pd.to_numeric(pme["ENERGIA"], errors="coerce").astype("Int64")
        pme = pme.dropna(subset=["DOMINIO"]).drop_duplicates(subset="DOMINIO")

        tipo_energia = tipo_energia_raw[["ENERGIA", "CONCEPTO"]].copy()
        tipo_energia["ENERGIA"] = pd.to_numeric(tipo_energia["ENERGIA"], errors="coerce").astype("Int64")
        tipo_energia["CONCEPTO"] = tipo_energia["CONCEPTO"].astype("string").str.strip().str.upper()
        tipo_energia = tipo_energia.dropna(subset=["ENERGIA"]).drop_duplicates(subset="ENERGIA")
        del pme_raw, tipo_energia_raw
        gc.collect()

        # 3. Abrir DuckDB con límite de memoria para no caer en OOM
        con = duckdb.connect(ruta_db)
        con.execute("SET memory_limit = '512MB'")
        con.execute("SET threads = 1")
        con.execute("SET preserve_insertion_order = false")
        con.execute(f"SET temp_directory = '{tmp_dir}'")

        con.register("nom_lineas_df", nom_lineas)
        con.register("nom_ramal_df", nom_ramal)
        con.register("pme_df", pme)
        con.register("tipo_energia_df", tipo_energia)

        # Vista cruda y detección de columnas (trim)
        con.execute(f"CREATE VIEW raw_src AS {sql_fuente}")
        cols_raw = [r[0] for r in con.execute("DESCRIBE raw_src").fetchall()]
        mapa_cols = {c.strip(): c for c in cols_raw}

        def col_num(nombre, default="0.0"):
            return f'COALESCE(TRY_CAST(r."{mapa_cols[nombre]}" AS DOUBLE), 0.0)' if nombre in mapa_cols else default

        def col_int(nombre):
            return f'TRY_CAST(r."{mapa_cols[nombre]}" AS BIGINT)' if nombre in mapa_cols else "CAST(NULL AS BIGINT)"

        def col_str(nombre):
            return f'UPPER(TRIM(CAST(r."{mapa_cols[nombre]}" AS VARCHAR)))' if nombre in mapa_cols else "CAST(NULL AS VARCHAR)"

        rec_expr = col_num("MONTO") if "MONTO" in mapa_cols else col_num("RECAUDACION")
        tar_expr = col_num("TARIFA") if "TARIFA" in mapa_cols else col_num("TARIFA BASE ITG")
        grupos_amba_sql = ", ".join(f"'{g}'" for g in GRUPOS_AMBA)
        contratos_ats_sql = ", ".join(str(c) for c in CONTRATOS_ATS)
        contratos_est_sql = ", ".join(str(c) for c in CONTRATOS_ESTUDIANTILES)

        # 4. Tabla enriquecida en DuckDB (streaming/disco, sin cargar todo en Pandas)
        con.execute(f"""
            CREATE TABLE d AS
            SELECT
                {col_int("ID_EMPRESA")} AS ID_EMPRESA,
                {col_int("ID_LINEA")} AS ID_LINEA,
                {col_int("INTERNO")} AS INTERNO,
                {col_int("RAMAL")} AS RAMAL,
                {col_str("DOMINIO")} AS DOMINIO,
                {col_str("MK")} AS MK,
                {tar_expr} AS TARIFA,
                {col_num("DEBITADO")} AS DEBITADO,
                {col_int("CONTRATO")} AS CONTRATO,
                {col_str("VIAJE INTEGRADO")} AS "VIAJE INTEGRADO",
                {col_num("DESCUENTO X INTEGRACION")} AS "DESCUENTO X INTEGRACION",
                {col_num("CANTIDAD_USOS")} AS CANTIDAD_USOS,
                {rec_expr} AS RECAUDACION,
                {col_num("TOTAL DESC POR INTEGRACION")} AS "TOTAL DESC POR INTEGRACION",
                {col_num("DESCUENTO_TOTAL")} AS DESCUENTO_TOTAL,
                {col_num("DESCUENTO_ATRIBUTOS")} AS DESCUENTO_ATRIBUTOS,
                {col_str("MEDIOS_DE_PAGO")} AS MEDIOS_DE_PAGO,

                COALESCE(nl.JURISDICCION, '{SIN_DATO}') AS JURISDICCION,
                COALESCE(nl.PROVINCIA, '{SIN_DATO}') AS PROVINCIA,
                COALESCE(nl.MUNICIPIO, '{SIN_DATO}') AS MUNICIPIO,
                COALESCE(nl.DEPARTAMENTO, '{SIN_DATO}') AS DEPARTAMENTO,
                COALESCE(nl.GRUPO_TARIFARIO, '{SIN_DATO}') AS GRUPO_TARIFARIO,
                COALESCE(nl.RAZON_SOCIAL, '{SIN_DATO}') AS RAZON_SOCIAL,
                COALESCE(nl.LINEA_SILAS_DNGFF, '{SIN_DATO}') AS LINEA_SILAS_DNGFF,
                COALESCE(nr.TIPO_SERVICIO, '{SIN_DATO}') AS TIPO_SERVICIO,

                CASE WHEN nl.GRUPO_TARIFARIO IS NOT NULL THEN 'SI' ELSE 'NO' END AS ES_BENEFICIARIA,
                CASE
                    WHEN UPPER(TRIM(nl.GRUPO_TARIFARIO)) IN ({grupos_amba_sql}) THEN 'SI'
                    WHEN UPPER(TRIM(nl.GRUPO_TARIFARIO)) = '{GRUPO_INP}' THEN 'AMBA - INP'
                    ELSE 'NO'
                END AS AMBA,
                CASE WHEN pm.ENERGIA IS NOT NULL THEN 'SI' ELSE 'NO' END AS EN_PARQUE_MOVIL,
                COALESCE(pm.ENERGIA, {ENERGIA_DEFECTO}) AS TIPO_ENERGIA,
                te.CONCEPTO AS ENERGIA_DESC,

                CASE WHEN {col_int("CONTRATO")} IN ({contratos_ats_sql}) THEN 1 ELSE 0 END AS _ES_ATS,
                CASE WHEN {col_int("CONTRATO")} IN ({contratos_est_sql}) THEN 1 ELSE 0 END AS _ES_EST,

                {col_num("TOTAL DESC POR INTEGRACION")} AS "COMP. ITG",
                {col_num("TOTAL DESC POR INTEGRACION")} / {iva} AS "COMP. ITG s/IVA",
                CASE WHEN {col_int("CONTRATO")} IN ({contratos_ats_sql}) THEN {col_num("DESCUENTO_ATRIBUTOS")} ELSE 0.0 END AS "COMP. ATS",
                (CASE WHEN {col_int("CONTRATO")} IN ({contratos_ats_sql}) THEN {col_num("DESCUENTO_ATRIBUTOS")} ELSE 0.0 END) / {iva} AS "COMP. ATS s/IVA",
                {col_num("DESCUENTO_TOTAL")} / {iva} AS "DESCUENTO_TOTAL s/IVA"
            FROM raw_src r
            LEFT JOIN nom_lineas_df nl ON {col_int("ID_LINEA")} = nl.ID_LINEA
            LEFT JOIN nom_ramal_df nr ON {col_int("RAMAL")} = nr.RAMAL
            LEFT JOIN pme_df pm ON {col_str("DOMINIO")} = pm.DOMINIO
            LEFT JOIN tipo_energia_df te ON COALESCE(pm.ENERGIA, {ENERGIA_DEFECTO}) = te.ENERGIA
        """)

        del nom_lineas, nom_ramal, pme, tipo_energia
        gc.collect()

        # 5. Aggregations directas en SQL -> solo bajan a Pandas los resúmenes livianos
        agg_std = """
            SUM(RECAUDACION) AS RECAUDACION,
            SUM(CANTIDAD_USOS) AS USOS,
            SUM(DESCUENTO_TOTAL) AS DESCUENTO_TOTAL,
            SUM("DESCUENTO_TOTAL s/IVA") AS DESCUENTO_TOTAL_sIVA,
            SUM("COMP. ITG") AS COMP_ITG,
            SUM("COMP. ITG s/IVA") AS COMP_ITG_sIVA,
            SUM("COMP. ATS") AS COMP_ATS,
            SUM("COMP. ATS s/IVA") AS COMP_ATS_sIVA
        """

        control_cobertura = con.execute(f"""
            SELECT ES_BENEFICIARIA, JURISDICCION, AMBA, {agg_std}, COUNT(DISTINCT ID_LINEA) AS LINEAS
            FROM d
            GROUP BY ES_BENEFICIARIA, JURISDICCION, AMBA
        """).df()

        resumen_compensacion = con.execute(f"""
            SELECT JURISDICCION, PROVINCIA, MUNICIPIO, GRUPO_TARIFARIO, AMBA, {agg_std}
            FROM d WHERE ES_BENEFICIARIA = 'SI'
            GROUP BY JURISDICCION, PROVINCIA, MUNICIPIO, GRUPO_TARIFARIO, AMBA
        """).df()

        resumen_unicos = con.execute("""
            SELECT PROVINCIA, GRUPO_TARIFARIO, AMBA,
                   COUNT(DISTINCT LINEA_SILAS_DNGFF) AS LINEAS_SILAS_UNICAS,
                   COUNT(DISTINCT ID_LINEA) AS ID_LINEAS_UNICAS,
                   COUNT(DISTINCT RAMAL) AS RAMALES_UNICOS,
                   COUNT(DISTINCT ID_EMPRESA) AS EMPRESAS_UNICAS,
                   COUNT(DISTINCT INTERNO) AS INTERNOS_UNICOS,
                   COUNT(DISTINCT DOMINIO) AS DOMINIOS_UNICOS
            FROM d WHERE ES_BENEFICIARIA = 'SI'
            GROUP BY PROVINCIA, GRUPO_TARIFARIO, AMBA
        """).df()

        resumen_energia = con.execute(f"""
            SELECT ID_LINEA, LINEA_SILAS_DNGFF, PROVINCIA, AMBA, ENERGIA_DESC, {agg_std}
            FROM d WHERE ES_BENEFICIARIA = 'SI' AND EN_PARQUE_MOVIL = 'SI'
            GROUP BY ID_LINEA, LINEA_SILAS_DNGFF, PROVINCIA, AMBA, ENERGIA_DESC
        """).df()

        resumen_contrato = con.execute("""
            SELECT CONTRATO, AMBA,
                   SUM(RECAUDACION) AS RECAUDACION,
                   SUM(CANTIDAD_USOS) AS USOS,
                   SUM("DESCUENTO_TOTAL s/IVA") AS DESCUENTO_TOTAL_sIVA,
                   SUM("COMP. ITG s/IVA") AS COMP_ITG_sIVA,
                   SUM("COMP. ATS s/IVA") AS COMP_ATS_sIVA,
                   SUM(DESCUENTO_ATRIBUTOS) AS ATRIBUTO_EN_BASE
            FROM d WHERE ES_BENEFICIARIA = 'SI'
            GROUP BY CONTRATO, AMBA
        """).df()

        resumen_medio_pago = con.execute(f"""
            SELECT MEDIOS_DE_PAGO, PROVINCIA, MUNICIPIO, GRUPO_TARIFARIO, AMBA, {agg_std}
            FROM d WHERE ES_BENEFICIARIA = 'SI'
            GROUP BY MEDIOS_DE_PAGO, PROVINCIA, MUNICIPIO, GRUPO_TARIFARIO, AMBA
        """).df()

        resumen_tarifario = con.execute("""
            SELECT PROVINCIA, MUNICIPIO, GRUPO_TARIFARIO, AMBA,
                   LINEA_SILAS_DNGFF, ID_LINEA, RAMAL, CONTRATO, TARIFA, DEBITADO,
                   SUM(CANTIDAD_USOS) AS USOS,
                   SUM(RECAUDACION) AS RECAUDACION,
                   SUM("TOTAL DESC POR INTEGRACION") AS "TOTAL DESC POR INTEGRACION",
                   SUM(DESCUENTO_ATRIBUTOS) AS DESCUENTO_ATRIBUTOS,
                   SUM(DESCUENTO_TOTAL) AS DESCUENTO_TOTAL
            FROM d WHERE ES_BENEFICIARIA = 'SI'
            GROUP BY PROVINCIA, MUNICIPIO, GRUPO_TARIFARIO, AMBA,
                     LINEA_SILAS_DNGFF, ID_LINEA, RAMAL, CONTRATO, TARIFA, DEBITADO
        """).df()

        resumen_tarifario_dominio = con.execute("""
            SELECT PROVINCIA, MUNICIPIO, GRUPO_TARIFARIO, AMBA,
                   LINEA_SILAS_DNGFF, ID_LINEA, RAMAL, CONTRATO, TARIFA, DEBITADO,
                   CASE WHEN TIPO_ENERGIA = 3 THEN 'NO' ELSE DOMINIO END AS DOMINIO,
                   TIPO_ENERGIA AS ENERGIA,
                   SUM(CANTIDAD_USOS) AS USOS,
                   SUM(RECAUDACION) AS RECAUDACION,
                   SUM("TOTAL DESC POR INTEGRACION") AS "TOTAL DESC POR INTEGRACION",
                   SUM(DESCUENTO_ATRIBUTOS) AS DESCUENTO_ATRIBUTOS,
                   SUM(DESCUENTO_TOTAL) AS DESCUENTO_TOTAL
            FROM d WHERE ES_BENEFICIARIA = 'SI'
            GROUP BY PROVINCIA, MUNICIPIO, GRUPO_TARIFARIO, AMBA,
                     LINEA_SILAS_DNGFF, ID_LINEA, RAMAL, CONTRATO, TARIFA, DEBITADO,
                     CASE WHEN TIPO_ENERGIA = 3 THEN 'NO' ELSE DOMINIO END, TIPO_ENERGIA
        """).df()

        no_benef_detalle = con.execute("""
            SELECT ID_LINEA, ID_EMPRESA,
                   string_agg(DISTINCT CAST(RAMAL AS VARCHAR), ', ' ORDER BY CAST(RAMAL AS VARCHAR)) AS RAMALES,
                   string_agg(DISTINCT CAST(CONTRATO AS VARCHAR), ', ' ORDER BY CAST(CONTRATO AS VARCHAR)) AS CONTRATOS,
                   SUM(RECAUDACION) AS RECAUDACION,
                   SUM(CANTIDAD_USOS) AS USOS,
                   SUM("DESCUENTO_TOTAL s/IVA") AS DESCUENTO_TOTAL_sIVA,
                   SUM("COMP. ITG s/IVA") AS COMP_ITG_sIVA,
                   SUM("COMP. ATS s/IVA") AS COMP_ATS_sIVA,
                   SUM(DESCUENTO_ATRIBUTOS) AS ATRIBUTO_EN_BASE
            FROM d WHERE ES_BENEFICIARIA = 'NO'
            GROUP BY ID_LINEA, ID_EMPRESA
            ORDER BY USOS DESC
        """).df()

        resumen_621 = con.execute("""
            SELECT JURISDICCION, PROVINCIA, MUNICIPIO, ID_EMPRESA,
                   RAZON_SOCIAL AS "RAZON SOCIAL",
                   ID_LINEA AS LINEA,
                   RAMAL,
                   SUM(RECAUDACION) AS "MONTO TOTAL COBRADO",
                   SUM(CANTIDAD_USOS) AS "CANTIDAD DE TRANSACCIONES",
                   SUM("COMP. ITG") AS "DESCUENTO TOTAL ITG",
                   SUM("COMP. ATS") AS "DESCUENTO TOTAL ATS",
                   FIRST(AMBA) AS AMBA
            FROM d WHERE ES_BENEFICIARIA = 'SI' AND CONTRATO = 621
            GROUP BY JURISDICCION, PROVINCIA, MUNICIPIO, ID_EMPRESA, RAZON_SOCIAL, ID_LINEA, RAMAL
        """).df()

        kpi_row = con.execute("""
            SELECT
                SUM(CASE WHEN ES_BENEFICIARIA = 'SI' THEN 1 ELSE 0 END),
                COUNT(DISTINCT CASE WHEN ES_BENEFICIARIA = 'SI' THEN ID_LINEA END),
                SUM(CASE WHEN ES_BENEFICIARIA = 'SI' THEN CANTIDAD_USOS ELSE 0 END),
                SUM(CASE WHEN ES_BENEFICIARIA = 'SI' THEN RECAUDACION ELSE 0 END),
                SUM(CASE WHEN ES_BENEFICIARIA = 'SI' THEN "COMP. ITG s/IVA" ELSE 0 END),
                SUM(CASE WHEN ES_BENEFICIARIA = 'SI' THEN "COMP. ATS s/IVA" ELSE 0 END),
                SUM(CASE WHEN ES_BENEFICIARIA = 'SI' THEN "COMP. ITG s/IVA" + "COMP. ATS s/IVA" ELSE 0 END),
                SUM(CASE WHEN ES_BENEFICIARIA = 'NO' THEN 1 ELSE 0 END),
                SUM(CASE WHEN ES_BENEFICIARIA = 'NO' THEN CANTIDAD_USOS ELSE 0 END),
                SUM(CASE WHEN ES_BENEFICIARIA = 'SI' AND ABS(ROUND((DEBITADO * CANTIDAD_USOS) - RECAUDACION, 2)) > 0.01 THEN 1 ELSE 0 END),
                SUM(CASE WHEN ES_BENEFICIARIA = 'SI' AND ABS(ROUND(("DESCUENTO X INTEGRACION" * CANTIDAD_USOS) - "COMP. ITG", 2)) > 0.01 THEN 1 ELSE 0 END),
                SUM(CASE WHEN ES_BENEFICIARIA = 'SI' AND ABS(ROUND(
                    (CASE WHEN _ES_ATS = 1 THEN (TARIFA - DEBITADO - "DESCUENTO X INTEGRACION") * CANTIDAD_USOS ELSE 0.0 END) - "COMP. ATS", 2
                )) > 0.01 THEN 1 ELSE 0 END)
            FROM d
        """).fetchone()

        hojas_madre = {
            "Resumen_Compensacion": resumen_compensacion,
            "Resumen_Unicos": resumen_unicos,
            "Resumen_Energia": resumen_energia,
            "Resumen_Contrato": resumen_contrato,
            "Resumen_MedioPago": resumen_medio_pago,
            "Control_Cobertura": control_cobertura,
            "Resumen_Tarifario": resumen_tarifario,
            "Resumen_Tarifario_Dominio": resumen_tarifario_dominio,
            "NoBenef_Detalle": no_benef_detalle,
        }

        kpis_madre = {
            "filas_benef": int(kpi_row[0] or 0),
            "lineas_benef": int(kpi_row[1] or 0),
            "usos_benef": float(kpi_row[2] or 0),
            "rec_benef": float(kpi_row[3] or 0),
            "comp_itg_siva": float(kpi_row[4] or 0),
            "comp_ats_siva": float(kpi_row[5] or 0),
            "comp_tot_siva": float(kpi_row[6] or 0),
            "filas_nobenef": int(kpi_row[7] or 0),
            "usos_nobenef": float(kpi_row[8] or 0),
            "dif_rec": int(kpi_row[9] or 0),
            "dif_itg": int(kpi_row[10] or 0),
            "dif_ats": int(kpi_row[11] or 0),
        }

        return hojas_madre, resumen_621, nom_ramal_raw, kpis_madre

    finally:
        if con is not None:
            con.close()
        import shutil
        shutil.rmtree(tmp_dir, ignore_errors=True)
        gc.collect()


def generar_zip_publicacion(hojas_dict: dict, kpis: dict, periodo: str) -> bytes:
    """Empaqueta todos los .parquet + meta.json en un ZIP listo para descomprimir en datos_publicados/."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        hojas_guardadas = []
        for nombre, df in hojas_dict.items():
            if isinstance(df, pd.DataFrame) and not df.empty:
                pq_buf = io.BytesIO()
                df.to_parquet(pq_buf, engine="pyarrow", index=False)
                zf.writestr(f"{nombre}.parquet", pq_buf.getvalue())
                hojas_guardadas.append(nombre)

        meta = {
            "periodo": periodo,
            "hojas": hojas_guardadas,
            "kpis": kpis,
        }
        zf.writestr("meta.json", json.dumps(meta, ensure_ascii=False, indent=2))
    return buf.getvalue()

def _ejecutar_cruce_621(resumen_621, f_nnss_621, iva):
    dggi = resumen_621.copy()
    nnss = pd.read_csv(f_nnss_621, sep=";", encoding="latin1")
    dggi.columns = dggi.columns.str.strip()
    nnss.columns = nnss.columns.str.strip()

    clave = ["ID_EMPRESA", "LINEA", "RAMAL"]
    cols_num = ["CANTIDAD DE TRANSACCIONES", "MONTO TOTAL COBRADO", "DESCUENTO TOTAL ITG", "DESCUENTO TOTAL ATS"]

    for df in (dggi, nnss):
        for c in clave:
            df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")
        for c in cols_num:
            df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0.0)
        df["AMBA"] = df["AMBA"].astype("string").str.strip().str.upper()

    dggi = dggi[dggi["AMBA"] == "SI"].copy()
    nnss = nnss[nnss["AMBA"] == "SI"].copy()

    dggi_grp = dggi.groupby(clave, as_index=False).agg({
        "JURISDICCION": "first", "RAZON SOCIAL": "first", "AMBA": "first",
        "CANTIDAD DE TRANSACCIONES": "sum", "MONTO TOTAL COBRADO": "sum",
        "DESCUENTO TOTAL ITG": "sum", "DESCUENTO TOTAL ATS": "sum",
    })
    nnss_grp = nnss.groupby(clave, as_index=False).agg({
        "JURISDICCION": "first", "PROVINCIA": "first", "MUNICIPIO": "first",
        "RAZON SOCIAL": "first", "AMBA": "first",
        "CANTIDAD DE TRANSACCIONES": "sum", "MONTO TOTAL COBRADO": "sum",
        "DESCUENTO TOTAL ITG": "sum", "DESCUENTO TOTAL ATS": "sum",
    })

    cruce = dggi_grp.merge(nnss_grp, on=clave, how="outer", suffixes=("_DGGI", "_NNSS"), indicator=True)
    for c in cols_num:
        cruce[f"{c}_DGGI"] = cruce[f"{c}_DGGI"].fillna(0.0)
        cruce[f"{c}_NNSS"] = cruce[f"{c}_NNSS"].fillna(0.0)

    cruce["JURISDICCION_REF"] = cruce["JURISDICCION_NNSS"].fillna(cruce["JURISDICCION_DGGI"])
    cruce["RAZON_SOCIAL_REF"] = cruce["RAZON SOCIAL_NNSS"].fillna(cruce["RAZON SOCIAL_DGGI"])

    cruce["DIF_TRX"] = cruce["CANTIDAD DE TRANSACCIONES_DGGI"] - cruce["CANTIDAD DE TRANSACCIONES_NNSS"]
    cruce["DIF_MONTO"] = (cruce["MONTO TOTAL COBRADO_DGGI"] - cruce["MONTO TOTAL COBRADO_NNSS"]).round(2)
    cruce["DIF_ITG"] = (cruce["DESCUENTO TOTAL ITG_DGGI"] - cruce["DESCUENTO TOTAL ITG_NNSS"]).round(2)
    cruce["DIF_ATS"] = (cruce["DESCUENTO TOTAL ATS_DGGI"] - cruce["DESCUENTO TOTAL ATS_NNSS"]).round(2)

    cruce["ATS_sIVA_DGGI"] = (cruce["DESCUENTO TOTAL ATS_DGGI"] / iva).round(2)
    cruce["ATS_sIVA_NNSS"] = (cruce["DESCUENTO TOTAL ATS_NNSS"] / iva).round(2)
    cruce["DIF_ATS_sIVA"] = (cruce["ATS_sIVA_DGGI"] - cruce["ATS_sIVA_NNSS"]).round(2)

    denom_d = cruce["MONTO TOTAL COBRADO_DGGI"] + cruce["DESCUENTO TOTAL ATS_DGGI"]
    denom_n = cruce["MONTO TOTAL COBRADO_NNSS"] + cruce["DESCUENTO TOTAL ATS_NNSS"]
    cruce["RATIO_ATS_DGGI_%"] = np.where(denom_d > 0, (cruce["DESCUENTO TOTAL ATS_DGGI"] / denom_d * 100).round(2), np.nan)
    cruce["RATIO_ATS_NNSS_%"] = np.where(denom_n > 0, (cruce["DESCUENTO TOTAL ATS_NNSS"] / denom_n * 100).round(2), np.nan)

    hay_dif = (
        (cruce["DIF_TRX"].abs() > 0) | (cruce["DIF_MONTO"].abs() > 0.05)
        | (cruce["DIF_ITG"].abs() > 0.05) | (cruce["DIF_ATS"].abs() > 0.05)
    )
    cruce["ESTADO"] = np.select(
        [cruce["_merge"] == "left_only", cruce["_merge"] == "right_only", hay_dif],
        ["SOLO_DGGI", "SOLO_NNSS (revisar NoBenef)", "CON_DIFERENCIAS"],
        default="OK",
    )
    cruce.drop(columns=["_merge"], inplace=True)

    resumen_jur = cruce.groupby("JURISDICCION_REF", dropna=False).agg(
        RAMALES=("RAMAL", "count"),
        OK=("ESTADO", lambda s: (s == "OK").sum()),
        CON_DIF=("ESTADO", lambda s: (s == "CON_DIFERENCIAS").sum()),
        SOLO_DGGI=("ESTADO", lambda s: (s == "SOLO_DGGI").sum()),
        SOLO_NNSS=("ESTADO", lambda s: (s == "SOLO_NNSS (revisar NoBenef)").sum()),
        TRX_DGGI=("CANTIDAD DE TRANSACCIONES_DGGI", "sum"),
        TRX_NNSS=("CANTIDAD DE TRANSACCIONES_NNSS", "sum"),
        DIF_TRX=("DIF_TRX", "sum"),
        ATS_DGGI=("DESCUENTO TOTAL ATS_DGGI", "sum"),
        ATS_NNSS=("DESCUENTO TOTAL ATS_NNSS", "sum"),
        DIF_ATS=("DIF_ATS", "sum"),
        ATS_sIVA_DGGI=("ATS_sIVA_DGGI", "sum"),
        ATS_sIVA_NNSS=("ATS_sIVA_NNSS", "sum"),
        DIF_ATS_sIVA=("DIF_ATS_sIVA", "sum"),
    ).reset_index()

    solo_dif = (
        cruce[cruce["ESTADO"] != "OK"]
        .assign(_abs_ats=lambda d: d["DIF_ATS"].abs())
        .sort_values(["ESTADO", "_abs_ats"], ascending=[True, False])
        .drop(columns=["_abs_ats"])
    )

    es_jn = cruce["JURISDICCION_REF"].astype("string").str.upper().str.contains("NAC|JN", na=False)
    alerta_ratio = cruce[
        es_jn & (
            (cruce["RATIO_ATS_DGGI_%"] < 52.0) | (cruce["RATIO_ATS_DGGI_%"] > 55.5)
            | (cruce["RATIO_ATS_NNSS_%"] < 52.0) | (cruce["RATIO_ATS_NNSS_%"] > 55.5)
        )
    ].sort_values("RATIO_ATS_DGGI_%")

    return {"Resumen_Jurisdiccion": resumen_jur, "Con_Diferencias": solo_dif, "Alerta_Ratio_ATS_JN": alerta_ratio, "Detalle_Completo": cruce}


def _generar_excels_m2(hojas_madre, resumen_621, cruce_621):
    """Genera los Excel de descarga una sola vez y devuelve sus bytes."""
    buf_madre = io.BytesIO()
    with pd.ExcelWriter(buf_madre, engine="openpyxl") as w:
        for h, t in hojas_madre.items():
            t.to_excel(w, index=False, sheet_name=h)

    buf_621 = io.BytesIO()
    with pd.ExcelWriter(buf_621, engine="openpyxl") as w:
        resumen_621.to_excel(w, index=False, sheet_name="ATS_621")

    bytes_cr = None
    if cruce_621 is not None:
        buf_cr = io.BytesIO()
        with pd.ExcelWriter(buf_cr, engine="openpyxl") as w:
            for h, t in cruce_621.items():
                t.to_excel(w, index=False, sheet_name=h)
        bytes_cr = buf_cr.getvalue()

    return buf_madre.getvalue(), buf_621.getvalue(), bytes_cr


def render():
    st.subheader("2. Preproceso Madre: Crudo NNSS → ITG + ATS (Contrato 621)")
    cfg = st.session_state["cfg"]

    modo = st.radio(
        "Origen de datos:",
        [
            "Procesar desde Crudo NNSS (Dggi_tarifa_ITG_DMK_New_*.csv)",
            "Ya tengo el DGGI_ITG_New_ATS_*.xlsx generado (cargar directo)",
        ],
        horizontal=True,
    )

    if "Crudo NNSS" in modo:
        c1, c2 = st.columns(2)
        with c1:
            f_dggi_raw = st.file_uploader("1. Crudo DGGI NNSS (Dggi_tarifa_ITG_DMK_New_*.parquet / .csv / .xlsx)", type=["parquet", "csv", "xlsx", "zip"], key="up_raw",)
            f_nom_univ = st.file_uploader("2. Nomenclador Interior/AMBA (07. Nomenclador_Interior_AMBA.xlsx)", type=["xlsx"], key="up_univ")
            f_parque = st.file_uploader("3. Parque Móvil - Energías (09. PARQUE MOVIL - ENERGIAS.xlsx)", type=["xlsx"], key="up_pm")
        with c2:
            f_nom_ramal = st.file_uploader("4. Nomenclador Ramal - TS (01. NOMENCLADOR RAMAL - TS.xlsx)", type=["xlsx"], key="up_ram")
            f_nom_gt = st.file_uploader("5. Nomenclador v2 (00. NOMENCLADOR.v2 — para Planilla Web M3)", type=["xlsx"], key="up_gt_m2")
            f_tarifas = st.file_uploader("6. Tarifas Informadas NNSS (Tarifas_N_* — para BE M4)", type=["xlsx"], key="up_tar_m2")

        with st.expander("🔍 Opcional: Cruce Comparativo ATS 621 vs. Trx_SN_contrato_621 (NNSS)", expanded=False):
            f_nnss_621 = st.file_uploader("Archivo NNSS Contrato 621 (Trx_SN_contrato_621_*_con_loc_entrega.csv)", type=["csv"], key="up_621")

        listo = all([f_dggi_raw, f_nom_univ, f_parque, f_nom_ramal, f_nom_gt, f_tarifas])

        if st.button("Iniciar proceso", type="primary", disabled=not listo, width="stretch"):
            try:
                with st.spinner("Procesando crudo NNSS, clasificando beneficiarias, calculando ITG/ATS y preparando descargas..."):
                    hojas_madre, resumen_621, nom_ramal_raw, kpis_madre = _ejecutar_preproceso_madre(
                        f_dggi_raw, f_nom_univ, f_nom_ramal, f_parque, cfg
                    )
                    cruce_621 = _ejecutar_cruce_621(resumen_621, f_nnss_621, cfg["IVA"]) if f_nnss_621 is not None else None
                    bytes_madre, bytes_621, bytes_cr = _generar_excels_m2(hojas_madre, resumen_621, cruce_621)

                    st.session_state["hojas_madre"] = hojas_madre
                    st.session_state["resumen_621"] = resumen_621
                    st.session_state["kpis_madre"] = kpis_madre
                    st.session_state["cruce_621"] = cruce_621
                    st.session_state["m2_excel_madre"] = bytes_madre
                    st.session_state["m2_excel_621"] = bytes_621
                    st.session_state["m2_excel_cr"] = bytes_cr

                    # Alimenta directo en memoria a los Módulos 3 y 4
                    st.session_state["df_dggi_dom"] = hojas_madre["Resumen_Tarifario_Dominio"]
                    st.session_state["df_dggi_tar"] = hojas_madre["Resumen_Tarifario"]
                    st.session_state["nom_ts"] = nom_ramal_raw
                    st.session_state["nom_gt"] = pd.read_excel(f_nom_gt, engine="openpyxl")

                    xls_tar = pd.ExcelFile(f_tarifas, engine="openpyxl")
                    hoja_tar = next(
                        (s for s in xls_tar.sheet_names if s.strip().lower().replace(" ", "") in ["base00", "base01", "tarifas"]),
                        xls_tar.sheet_names[0],
                    )
                    st.session_state["tarifas_ns"] = pd.read_excel(xls_tar, sheet_name=hoja_tar)

                    st.session_state["bases_cargadas"] = True
                    st.success("✅ Preproceso Madre completado. `Resumen_Tarifario_Dominio` y `Resumen_Tarifario` listos en memoria.")
            except Exception as e:
                st.error(f"❌ Error en el preproceso: {e}")

        if st.session_state.get("kpis_madre"):
            kp = st.session_state["kpis_madre"]
            st.divider()
            st.markdown("#### 📊 Resumen — Líneas Beneficiarias")
            m1, m2, m3, m4 = st.columns(4)
            m1.metric("Usos Beneficiarias", fmt_int(kp["usos_benef"]), delta=f"{fmt_int(kp['lineas_benef'])} líneas")
            m2.metric("Recaudación Total", fmt_ars(kp["rec_benef"]))
            m3.metric("COMP. ITG s/IVA", fmt_ars(kp["comp_itg_siva"]))
            m4.metric("COMP. ATS s/IVA", fmt_ars(kp["comp_ats_siva"]), delta=f"Total s/IVA: {fmt_ars(kp['comp_tot_siva'])}", delta_color="off")

            st.caption(
                f"Control recálculo vs. base: DIF_REC={kp['dif_rec']} | DIF_ITG={kp['dif_itg']} | DIF_ATS={kp['dif_ats']} · "
                f"No Beneficiarias: {fmt_int(kp['filas_nobenef'])} filas ({fmt_int(kp['usos_nobenef'])} usos)."
            )

            if st.session_state.get("cruce_621"):
                cr = st.session_state["cruce_621"]
                st.markdown("#### ⚖️ Cruce ATS 621 — DGGI vs. NNSS (AMBA)")
                st.dataframe(cr["Resumen_Jurisdiccion"], width="stretch", hide_index=True)
                if len(cr["Alerta_Ratio_ATS_JN"]) > 0:
                    st.warning(f"⚠️ {len(cr['Alerta_Ratio_ATS_JN'])} ramales JN AMBA tienen Ratio ATS fuera de [52% - 55,5%].")

            # Si estaban los datos de una corrida previa pero no los bytes, los genera una sola vez
            if "m2_excel_madre" not in st.session_state:
                with st.spinner("Preparando archivos de descarga..."):
                    b_m, b_6, b_c = _generar_excels_m2(
                        st.session_state["hojas_madre"],
                        st.session_state["resumen_621"],
                        st.session_state.get("cruce_621"),
                    )
                    st.session_state["m2_excel_madre"] = b_m
                    st.session_state["m2_excel_621"] = b_6
                    st.session_state["m2_excel_cr"] = b_c

            st.divider()
            d1, d2, d3 = st.columns(3)
            with d1:
                st.download_button(
                    f"⬇️ DGGI_ITG_New_ATS_{cfg['MES_NOMBRE']}.xlsx",
                    data=st.session_state["m2_excel_madre"],
                    file_name=f"DGGI_ITG_New_ATS_{cfg['MES_NOMBRE']}.xlsx",
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    width="stretch",
                )
            with d2:
                st.download_button(
                    f"⬇️ ..._ATS_621_{cfg['MES_NOMBRE']}.xlsx",
                    data=st.session_state["m2_excel_621"],
                    file_name=f"DGGI_ITG_New_ATS_{cfg['MES_NOMBRE']}_ATS_621.xlsx",
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    width="stretch",
                )
            with d3:
                if st.session_state.get("m2_excel_cr") is not None:
                    st.download_button(
                        f"⬇️ Cruce_ATS621_DGGI_vs_NNSS_{cfg['MES_NOMBRE']}.xlsx",
                        data=st.session_state["m2_excel_cr"],
                        file_name=f"Cruce_ATS621_DGGI_vs_NNSS_{cfg['MES_NOMBRE']}.xlsx",
                        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                        width="stretch",
                    )

                    
                hojas_pub = st.session_state.get("hojas_madre")
                kpis_pub = st.session_state.get("kpis_madre", {})
                if hojas_pub:
                zip_pub = generar_zip_publicacion(
                    hojas_pub,
                    kpis_pub,
                    periodo=f"{cfg['ANIO']}-{cfg['MES_NOMBRE']}",
                )
                st.download_button(
                    "📦 Descargar paquete publicado (para datos_publicados/)",
                    data=zip_pub,
                    file_name=f"datos_publicados_{cfg['ANIO']}_{cfg['MES_NOMBRE']}.zip",
                    mime="application/zip",
                )

    else:
        # Modo B: Carga directa de DGGI_ITG_New_ATS ya procesado
        c1, c2 = st.columns(2)
        with c1:
            f_dggi = st.file_uploader("1. DGGI_ITG_New_ATS_*.xlsx ya procesado", type=["xlsx"], key="up_dggi_b")
            f_tarifas = st.file_uploader("2. Tarifas Informadas NNSS (Base00/Base01)", type=["xlsx"], key="up_tar_b")
        with c2:
            f_nom_gt = st.file_uploader("3. Nomenclador v2 (ID_LINEA, CUIT)", type=["xlsx"], key="up_gt_b")
            f_nom_ts = st.file_uploader("4. Nomenclador Ramal - TS (IdRamalNS)", type=["xlsx"], key="up_ts_b")

        if st.button("📥 Cargar Bases Procesadas", type="primary", disabled=not all([f_dggi, f_tarifas, f_nom_gt, f_nom_ts]), width="stretch"):
            st.session_state["df_dggi_dom"] = pd.read_excel(f_dggi, sheet_name="Resumen_Tarifario_Dominio", engine="openpyxl")
            st.session_state["df_dggi_tar"] = pd.read_excel(f_dggi, sheet_name="Resumen_Tarifario", engine="openpyxl")
            xls_tar = pd.ExcelFile(f_tarifas, engine="openpyxl")
            hoja_tar = next((s for s in xls_tar.sheet_names if s.strip().lower().replace(" ", "") in ["base00", "base01", "tarifas"]), xls_tar.sheet_names[0])
            st.session_state["tarifas_ns"] = pd.read_excel(xls_tar, sheet_name=hoja_tar)
            st.session_state["nom_gt"] = pd.read_excel(f_nom_gt, engine="openpyxl")
            st.session_state["nom_ts"] = pd.read_excel(f_nom_ts, engine="openpyxl")
            st.session_state["bases_cargadas"] = True
            st.success("✅ Bases cargadas correctamente.")

    # Auditoría Ratio Efectivo ATS JN AMBA (común a ambos modos)
    if st.session_state["bases_cargadas"] and st.session_state["df_dggi_tar"] is not None:
        df_tar = st.session_state["df_dggi_tar"]
        mask_jn_621 = (
            df_tar["GRUPO_TARIFARIO"].isin(["SGI", "SGII", "SGIKM"])
            & (pd.to_numeric(df_tar["CONTRATO"], errors="coerce") == 621)
        )
        monto_621 = pd.to_numeric(df_tar.loc[mask_jn_621, "RECAUDACION"], errors="coerce").fillna(0).sum()
        ats_621 = pd.to_numeric(df_tar.loc[mask_jn_621, "DESCUENTO_ATRIBUTOS"], errors="coerce").fillna(0).sum()
        ratio_ats = (ats_621 / (monto_621 + ats_621) * 100) if (monto_621 + ats_621) > 0 else 0.0
        en_rango = 52.0 <= ratio_ats <= 55.5

        st.divider()
        st.metric(
            "Ratio Efectivo ATS — JN AMBA (Contrato 621) [Banda esperada: 52,0% - 55,5%]",
            f"{ratio_ats:.2f}%",
            delta="OK en banda" if en_rango else "REVISAR DESVÍO",
            delta_color="normal" if en_rango else "inverse",
        )
