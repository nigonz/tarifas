import gc
import io
import numpy as np
import pandas as pd
import streamlit as st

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
    iva = cfg["IVA"]

    # 3. Carga de datos optimizada

    nombre_raw = f_dggi_raw.name.lower()
    if nombre_raw.endswith(".parquet"):
        df = pd.read_parquet(f_dggi_raw, engine="pyarrow")
    elif nombre_raw.endswith(".csv"):
        df = pd.read_csv(f_dggi_raw, encoding="ISO-8859-1", delimiter=";", low_memory=False)
    elif nombre_raw.endswith(".zip"):
        df = pd.read_csv(f_dggi_raw, compression="zip", encoding="ISO-8859-1", delimiter=";", low_memory=False)
    else:
        df = pd.read_excel(f_dggi_raw, engine="openpyxl")

    nom_lineas_raw = _leer_hoja_flexible(f_nom_univ, ["Nomenclador_Interior"], fallback_primera=True)
    nom_ramal_raw = _leer_hoja_flexible(f_nom_ramal, ["NOMENCLADOR TS"], fallback_primera=True)
    pme_raw = _leer_hoja_flexible(f_parque, ["Nomenclador_PM_E"])
    tipo_energia_raw = _leer_hoja_flexible(f_parque, ["Tipo_Energia"])

    # 4. Normalización in-place
    df.columns = df.columns.str.strip()
    df.rename(columns={"MONTO": "RECAUDACION"}, inplace=True)

    for c in ["DOMINIO", "MK", "VIAJE INTEGRADO", "MEDIOS_DE_PAGO"]:
        if c in df.columns:
            df[c] = df[c].astype("string").str.strip().str.upper()

    for c in ["TARIFA", "DEBITADO", "DESCUENTO X INTEGRACION", "CANTIDAD_USOS", "RECAUDACION",
              "TOTAL DESC POR INTEGRACION", "DESCUENTO_TOTAL", "DESCUENTO_ATRIBUTOS"]:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0)

    for c in ["ID_EMPRESA", "ID_LINEA", "RAMAL", "CONTRATO", "INTERNO"]:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")

    # 5. Nomenclador de líneas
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

    # 6. Nomenclador ramal y Parque Móvil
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

    mapa_energia = dict(zip(
        pd.to_numeric(tipo_energia_raw["ENERGIA"], errors="coerce"),
        tipo_energia_raw["CONCEPTO"].astype(str).str.strip().str.upper(),
    ))
    del pme_raw, tipo_energia_raw
    gc.collect()

    # 7. Enriquecimiento
    d = df.merge(nom_lineas, on="ID_LINEA", how="left", validate="m:1")
    del df, nom_lineas
    d = d.merge(nom_ramal, on="RAMAL", how="left", validate="m:1")
    del nom_ramal
    d = d.merge(pme, on="DOMINIO", how="left", validate="m:1")
    del pme
    gc.collect()

    d["ES_BENEFICIARIA"] = np.where(d["GRUPO_TARIFARIO"].notna(), "SI", "NO")
    gt_upper = d["GRUPO_TARIFARIO"].astype("string").str.strip().str.upper()
    es_amba = gt_upper.isin(GRUPOS_AMBA).fillna(False).to_numpy()
    es_inp = gt_upper.eq(GRUPO_INP).fillna(False).to_numpy()
    d["AMBA"] = np.select([es_amba, es_inp], ["SI", "AMBA - INP"], default="NO")

    d["EN_PARQUE_MOVIL"] = np.where(d["ENERGIA"].notna(), "SI", "NO")
    d["TIPO_ENERGIA"] = d["ENERGIA"].fillna(ENERGIA_DEFECTO).astype("Int64")
    d["ENERGIA_DESC"] = d["TIPO_ENERGIA"].map(mapa_energia).astype("string")
    d.drop(columns="ENERGIA", inplace=True)

    for c in ["JURISDICCION", "PROVINCIA", "MUNICIPIO", "DEPARTAMENTO", "GRUPO_TARIFARIO",
              "RAZON_SOCIAL", "LINEA_SILAS_DNGFF", "TIPO_SERVICIO"]:
        d[c] = d[c].astype("string").fillna(SIN_DATO)

    sin_emp = d["ID_EMPRESA_NOM"].isna().to_numpy()
    misma_emp = (d["ID_EMPRESA"] == d["ID_EMPRESA_NOM"]).fillna(False).to_numpy()
    d["COINCIDE_EMPRESA"] = np.select([sin_emp, misma_emp], [SIN_DATO, "SI"], default="NO")

    # 8. Marcas de beneficio
    d["ES_INTEGRADO"] = np.where(d["VIAJE INTEGRADO"].astype("string").eq("SI"), "SI", "NO")
    es_ats = d["CONTRATO"].isin(CONTRATOS_ATS).to_numpy()
    es_est = d["CONTRATO"].isin(CONTRATOS_ESTUDIANTILES).to_numpy()
    tiene_desc = (d["DESCUENTO_ATRIBUTOS"] > 0).to_numpy()

    d["ES_ATS"] = np.where(es_ats, "SI", "NO")
    d["ES_ESTUDIANTIL"] = np.where(es_est, "SI", "NO")
    d["ES_OTRO_BENEFICIO"] = np.where(tiene_desc & ~es_ats & ~es_est, "SI", "NO")
    d["TIPO_BENEFICIO"] = np.select(
        [es_ats, es_est, tiene_desc & ~es_ats & ~es_est],
        ["ATS", "ESTUDIANTIL", "OTRO BENEFICIO"],
        default="SIN BENEFICIO",
    )

    # 9. Compensaciones y controles (sin duplicar columnas intermedias innecesarias)
    u = d["CANTIDAD_USOS"]
    d["COMP. ITG"] = d["TOTAL DESC POR INTEGRACION"]
    d["COMP. ITG s/IVA"] = d["COMP. ITG"] / iva
    d["COMP. ATS"] = np.where(es_ats, d["DESCUENTO_ATRIBUTOS"], 0.0)
    d["COMP. ATS s/IVA"] = d["COMP. ATS"] / iva
    d["DESCUENTO_TOTAL s/IVA"] = d["DESCUENTO_TOTAL"] / iva
    d["COMP. TOTAL s/IVA"] = d["COMP. ITG s/IVA"] + d["COMP. ATS s/IVA"]

    d["DIF_RECAUDACION"] = ((d["DEBITADO"] * u) - d["RECAUDACION"]).round(2)
    d["DIF_DESC_TOTAL"] = (((d["TARIFA"] - d["DEBITADO"]) * u) - d["DESCUENTO_TOTAL"]).round(2)
    d["DIF_ITG"] = ((d["DESCUENTO X INTEGRACION"] * u) - d["COMP. ITG"]).round(2)
    d["DIF_ATS"] = (np.where(es_ats, (d["TARIFA"] - d["DEBITADO"] - d["DESCUENTO X INTEGRACION"]) * u, 0.0) - d["COMP. ATS"]).round(2)

    # Optimización de memoria: pasar columnas de baja cardinalidad a category antes de agrupar
    for c in ["JURISDICCION", "PROVINCIA", "MUNICIPIO", "GRUPO_TARIFARIO", "AMBA", "ES_BENEFICIARIA", "MEDIOS_DE_PAGO", "ENERGIA_DESC"]:
        if c in d.columns:
            d[c] = d[c].astype("category")

    agg_std = dict(
        RECAUDACION=("RECAUDACION", "sum"),
        USOS=("CANTIDAD_USOS", "sum"),
        DESCUENTO_TOTAL=("DESCUENTO_TOTAL", "sum"),
        DESCUENTO_TOTAL_sIVA=("DESCUENTO_TOTAL s/IVA", "sum"),
        COMP_ITG=("COMP. ITG", "sum"),
        COMP_ITG_sIVA=("COMP. ITG s/IVA", "sum"),
        COMP_ATS=("COMP. ATS", "sum"),
        COMP_ATS_sIVA=("COMP. ATS s/IVA", "sum"),
    )

    control_cobertura = d.groupby(["ES_BENEFICIARIA", "JURISDICCION", "AMBA"], dropna=False, observed=True).agg(
        **agg_std, LINEAS=("ID_LINEA", "nunique")
    ).reset_index()

    # 10. Separación Beneficiarias / No Beneficiarias
    mask_benef = d["ES_BENEFICIARIA"].eq("SI").to_numpy()
    df_no_benef = d.loc[~mask_benef].copy()
    df_final = d.loc[mask_benef].copy()
    del d
    gc.collect()

    resumen_compensacion = df_final.groupby(
        ["JURISDICCION", "PROVINCIA", "MUNICIPIO", "GRUPO_TARIFARIO", "AMBA"], dropna=False, observed=True
    ).agg(**agg_std).reset_index()

    resumen_unicos = df_final.groupby(["PROVINCIA", "GRUPO_TARIFARIO", "AMBA"], dropna=False, observed=True).agg(
        LINEAS_SILAS_UNICAS=("LINEA_SILAS_DNGFF", "nunique"),
        ID_LINEAS_UNICAS=("ID_LINEA", "nunique"),
        RAMALES_UNICOS=("RAMAL", "nunique"),
        EMPRESAS_UNICAS=("ID_EMPRESA", "nunique"),
        INTERNOS_UNICOS=("INTERNO", "nunique"),
        DOMINIOS_UNICOS=("DOMINIO", "nunique"),
    ).reset_index()

    resumen_energia = df_final[df_final["EN_PARQUE_MOVIL"] == "SI"].groupby(
        ["ID_LINEA", "LINEA_SILAS_DNGFF", "PROVINCIA", "AMBA", "ENERGIA_DESC"], dropna=False, observed=True
    ).agg(**agg_std).reset_index()

    resumen_contrato = df_final.groupby(["CONTRATO", "AMBA"], dropna=False, observed=True).agg(
        RECAUDACION=("RECAUDACION", "sum"),
        USOS=("CANTIDAD_USOS", "sum"),
        DESCUENTO_TOTAL_sIVA=("DESCUENTO_TOTAL s/IVA", "sum"),
        COMP_ITG_sIVA=("COMP. ITG s/IVA", "sum"),
        COMP_ATS_sIVA=("COMP. ATS s/IVA", "sum"),
        ATRIBUTO_EN_BASE=("DESCUENTO_ATRIBUTOS", "sum"),
    ).reset_index()

    resumen_medio_pago = df_final.groupby(
        ["MEDIOS_DE_PAGO", "PROVINCIA", "MUNICIPIO", "GRUPO_TARIFARIO", "AMBA"], dropna=False, observed=True
    ).agg(**agg_std).reset_index()

    claves_tar = ["PROVINCIA", "MUNICIPIO", "GRUPO_TARIFARIO", "AMBA",
                  "LINEA_SILAS_DNGFF", "ID_LINEA", "RAMAL", "CONTRATO", "TARIFA", "DEBITADO"]

    resumen_tarifario = df_final.groupby(claves_tar, dropna=False, observed=True).agg(
        USOS=("CANTIDAD_USOS", "sum"),
        RECAUDACION=("RECAUDACION", "sum"),
        **{"TOTAL DESC POR INTEGRACION": ("TOTAL DESC POR INTEGRACION", "sum")},
        DESCUENTO_ATRIBUTOS=("DESCUENTO_ATRIBUTOS", "sum"),
        DESCUENTO_TOTAL=("DESCUENTO_TOTAL", "sum"),
    ).reset_index()

    # 12b. Resumen Tarifario Dominio (para Rama A)
    cols_12b = claves_tar + [
        "DOMINIO", "TIPO_ENERGIA", "CANTIDAD_USOS", "RECAUDACION",
        "TOTAL DESC POR INTEGRACION", "DESCUENTO_ATRIBUTOS", "DESCUENTO_TOTAL"
    ]
    df_td = df_final[cols_12b].copy()
    es_gasoil = (df_td["TIPO_ENERGIA"] == 3).fillna(False).to_numpy()
    df_td["DOMINIO"] = np.where(es_gasoil, "NO", df_td["DOMINIO"])
    df_td["ENERGIA"] = df_td["TIPO_ENERGIA"]

    resumen_tarifario_dominio = df_td.groupby(claves_tar + ["DOMINIO", "ENERGIA"], dropna=False, observed=True).agg(
        USOS=("CANTIDAD_USOS", "sum"),
        RECAUDACION=("RECAUDACION", "sum"),
        **{"TOTAL DESC POR INTEGRACION": ("TOTAL DESC POR INTEGRACION", "sum")},
        DESCUENTO_ATRIBUTOS=("DESCUENTO_ATRIBUTOS", "sum"),
        DESCUENTO_TOTAL=("DESCUENTO_TOTAL", "sum"),
    ).reset_index()
    del df_td
    gc.collect()

    def _listar(s):
        return ", ".join(str(v) for v in sorted(s.dropna().unique()))

    no_benef_detalle = (
        df_no_benef.groupby(["ID_LINEA", "ID_EMPRESA"], dropna=False, observed=True)
        .agg(
            RAMALES=("RAMAL", _listar),
            CONTRATOS=("CONTRATO", _listar),
            RECAUDACION=("RECAUDACION", "sum"),
            USOS=("CANTIDAD_USOS", "sum"),
            DESCUENTO_TOTAL_sIVA=("DESCUENTO_TOTAL s/IVA", "sum"),
            COMP_ITG_sIVA=("COMP. ITG s/IVA", "sum"),
            COMP_ATS_sIVA=("COMP. ATS s/IVA", "sum"),
            ATRIBUTO_EN_BASE=("DESCUENTO_ATRIBUTOS", "sum"),
        )
        .reset_index()
        .sort_values("USOS", ascending=False)
    )

    # 14. Contrato 621 (ATS)
    base_621 = df_final[df_final["CONTRATO"] == 621]
    resumen_621 = (
        base_621.groupby(
            ["JURISDICCION", "PROVINCIA", "MUNICIPIO", "ID_EMPRESA", "RAZON_SOCIAL", "ID_LINEA", "RAMAL"],
            dropna=False,
            observed=True,
        )
        .agg(
            **{"MONTO TOTAL COBRADO": ("RECAUDACION", "sum")},
            **{"CANTIDAD DE TRANSACCIONES": ("CANTIDAD_USOS", "sum")},
            **{"DESCUENTO TOTAL ITG": ("COMP. ITG", "sum")},
            **{"DESCUENTO TOTAL ATS": ("COMP. ATS", "sum")},
            AMBA=("AMBA", "first"),
        )
        .reset_index()
        .rename(columns={"ID_LINEA": "LINEA", "RAZON_SOCIAL": "RAZON SOCIAL"})
    )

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
        "filas_benef": len(df_final),
        "lineas_benef": df_final["ID_LINEA"].nunique(),
        "usos_benef": df_final["CANTIDAD_USOS"].sum(),
        "rec_benef": df_final["RECAUDACION"].sum(),
        "comp_itg_siva": df_final["COMP. ITG s/IVA"].sum(),
        "comp_ats_siva": df_final["COMP. ATS s/IVA"].sum(),
        "comp_tot_siva": df_final["COMP. TOTAL s/IVA"].sum(),
        "filas_nobenef": len(df_no_benef),
        "usos_nobenef": df_no_benef["CANTIDAD_USOS"].sum(),
        "dif_rec": (df_final["DIF_RECAUDACION"].abs() > 0.01).sum(),
        "dif_itg": (df_final["DIF_ITG"].abs() > 0.01).sum(),
        "dif_ats": (df_final["DIF_ATS"].abs() > 0.01).sum(),
    }

    del df_final, df_no_benef
    gc.collect()

    return hojas_madre, resumen_621, nom_ramal_raw, kpis_madre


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
