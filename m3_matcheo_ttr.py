import io
import numpy as np
import pandas as pd
import streamlit as st

LINEAS_LA_PLATA = [
    "LP506", "LP504", "LP508", "LP561", "LP501", "LP502", "LP520",
    "LP518", "LP53A", "LP53B", "275", "307", "202", "215", "225",
    "214", "273", "414", "418",
]

fmt_int = lambda x: f"{x:,.0f}".replace(",", ".")
fmt_ars = lambda x: f"$ {x:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _ejecutar_matcheo_ttr(df_dggi_dom, nom_ts, nom_gt, ttr_reso, ttr_sgii, dicc_ttr, cfg):
    cols_ttr = [
        "LINEA_SILAS_DNGFF", "PROVINCIA", "MUNICIPIO", "GRUPO_TARIFARIO",
        "ID_LINEA", "RAMAL", "DOMINIO", "ENERGIA", "CONTRATO", "TARIFA",
        "DEBITADO", "USOS",
    ]
    _df2_ = df_dggi_dom[cols_ttr].copy()
    _df2_ = _df2_[_df2_["GRUPO_TARIFARIO"].isin(["SGI", "SGII", "SGIKM"])].copy()

    for col_num in ["USOS", "TARIFA"]:
        _df2_[col_num] = pd.to_numeric(
            _df2_[col_num].astype(str).str.replace(",", "", regex=False), errors="coerce"
        ).fillna(0)

    _df2_["TARIFA"] = _df2_["TARIFA"].round(2)
    _df2_["LINEA_SILAS_DNGFF"] = _df2_["LINEA_SILAS_DNGFF"].astype(str)
    _df2_["RAMAL"] = _df2_["RAMAL"].astype(str)
    _df2_["LaPlata"] = _df2_["LINEA_SILAS_DNGFF"].isin(LINEAS_LA_PLATA).astype(int)

    nom_ts_clean = nom_ts[["IdRamalNS", "TIPO DE SERVICIO FINAL"]].copy()
    nom_ts_clean["IdRamalNS"] = nom_ts_clean["IdRamalNS"].astype(str)
    nom_ts_clean = nom_ts_clean.drop_duplicates(subset="IdRamalNS")

    _df2_ = _df2_.merge(nom_ts_clean, how="left", left_on="RAMAL", right_on="IdRamalNS")
    _df2_.drop(columns="IdRamalNS", inplace=True)
    _df2_.rename(columns={"TIPO DE SERVICIO FINAL": "TipoServicio"}, inplace=True)
    _df2_["TipoServicio2"] = _df2_["TipoServicio"].replace("SR", "E")

    _df2_["sin_nominalizar"] = (_df2_["CONTRATO"] == 627).astype(int)
    _df2_["PASES"] = ((_df2_["TARIFA"] >= 0) & (_df2_["TARIFA"] <= 0.5)).astype(int)

    d_jn = dicc_ttr["JN"]
    d_pba = dicc_ttr["PBA"]

    min_1scn = d_jn["1SCN"][0]
    _df2_["FILTRO_1"] = ((_df2_["TARIFA"] < (min_1scn - 0.5)) & (_df2_["TARIFA"] > 0.5)).astype(int)

    nuevas_cols = {}
    t = _df2_["TARIFA"]
    p = _df2_["PASES"]
    sn = _df2_["sin_nominalizar"]
    ts = _df2_["TipoServicio"]
    ts2 = _df2_["TipoServicio2"]
    lp = _df2_["LaPlata"]

    # 1. Familia S JN (N y SN)
    for cod in ["CN", "EN", "EAN"]:
        for sec in range(1, 6):
            k = f"{sec}S{cod}"
            li, ls = d_jn[k]
            nuevas_cols[k] = np.where((t >= li - 0.5) & (t <= ls + 0.05) & (p == 0) & (sn != 1) & (ts != "SR") & (lp != 1), 1, 0)

    for cod in ["CSN", "ESN", "EASN"]:
        for sec in range(1, 6):
            k = f"{sec}S{cod}"
            li, ls = d_jn[k]
            nuevas_cols[k] = np.where((t >= li - 0.5) & (t <= ls + 0.05) & (p == 0) & (sn == 1) & (ts != "SR") & (lp != 1), 1, 0)

    # 2. Mínimo 1-4KM JN (N y SN)
    for cod, tipo in [("CN", "C"), ("EN", "E"), ("EAN", "EA")]:
        k = f"1-4KM{cod}"
        li, ls = d_jn[k]
        nuevas_cols[k] = np.where((t >= li - 0.5) & (t <= ls + 0.05) & (p == 0) & (sn != 1) & (ts2 == tipo), 1, 0)

    for cod, tipo in [("CSN", "C"), ("ESN", "E"), ("EASN", "EA")]:
        k = f"1-4KM{cod}"
        li, ls = d_jn[k]
        nuevas_cols[k] = np.where((t >= li - 0.5) & (t <= ls + 0.05) & (p == 0) & (sn == 1) & (ts2 == tipo), 1, 0)

    # 3. La Plata (desde grilla PBA calculada en M1)
    for cod in ["CN", "EN"]:
        for sec in range(1, 6):
            k = f"{sec}S{cod}LP"
            li, ls = d_pba[k]
            nuevas_cols[k] = np.where((t >= li - 0.5) & (t <= ls + 0.05) & (p == 0) & (sn != 1) & (lp == 1), 1, 0)

    for cod in ["CSN", "ESN"]:
        for sec in range(1, 6):
            k = f"{sec}S{cod}LP"
            li, ls = d_pba[k]
            nuevas_cols[k] = np.where((t >= li - 0.5) & (t <= ls + 0.05) & (p == 0) & (sn == 1) & (lp == 1), 1, 0)

    # 4. KP JN (N y SN)
    for cod, tipo in [("CN", "C"), ("EN", "E"), ("EAN", "EA")]:
        for sec in range(5, 10):
            k = f"{sec}KP{cod}"
            li, ls = d_jn[k]
            nuevas_cols[k] = np.where((t >= li - 0.5) & (t < ls - 0.5) & (p == 0) & (sn != 1) & (ts2 == tipo), sec, 0)

    for cod, tipo in [("CSN", "C"), ("ESN", "E"), ("EASN", "EA")]:
        for sec in range(5, 10):
            k = f"{sec}KP{cod}"
            li, ls = d_jn[k]
            nuevas_cols[k] = np.where((t >= li - 0.5) & (t < ls - 0.5) & (p == 0) & (sn == 1) & (ts2 == tipo), sec, 0)

    # 5. Servicio Semi Rápido JN (N y SN)
    for sec in range(1, 6):
        k_n = f"{sec}SRN"
        if k_n in d_jn:
            li, ls = d_jn[k_n]
            nuevas_cols[k_n] = np.where((t >= li - 0.5) & (t <= ls + 0.05) & (p == 0) & (sn != 1) & (ts == "SR"), 1, 0)
        k_sn = f"{sec}SRSN"
        if k_sn in d_jn:
            li, ls = d_jn[k_sn]
            nuevas_cols[k_sn] = np.where((t >= li - 0.5) & (t <= ls + 0.05) & (p == 0) & (sn == 1) & (ts == "SR"), 1, 0)

    _df2_ = pd.concat([_df2_, pd.DataFrame(nuevas_cols, index=_df2_.index)], axis=1)

    # 6. Bandas Puente 1-4KM...2 dinámicas
    columnas_srn_srsn = [f"{i}SRN" for i in range(1, 6)] + [f"{i}SRSN" for i in range(1, 6)]
    columnas_snlp_all = [f"{i}S{c}LP" for c in ["CN", "EN", "CSN", "ESN"] for i in range(1, 6)]

    puente_specs = [
        ("1-4KMCN2",  False, ["1SCN","2SCN","3SCN","4SCN","5SCN","1SCNLP","2SCNLP","3SCNLP","4SCNLP","5SCNLP","1-4KMCN"]),
        ("1-4KMEN2",  False, ["1SEN","2SEN","3SEN","4SEN","5SEN","1SENLP","2SENLP","3SENLP","4SENLP","5SENLP","1-4KMEN","5KPCN","6KPCN","7KPCN","8KPCN","9KPCN"]),
        ("1-4KMEAN2", False, ["1SEAN","2SEAN","3SEAN","4SEAN","5SEAN","1-4KMEAN","5KPCN","6KPCN","7KPCN","8KPCN","9KPCN","5KPEN","6KPEN","7KPEN","8KPEN","9KPEN"] + columnas_snlp_all),
        ("1-4KMCSN2", True,  ["1
