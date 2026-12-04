import io
import numpy as np
import pandas as pd
import streamlit as st

LINEAS_LA_PLATA = [
    "LP506", "LP504", "LP508", "LP561", "LP501", "LP502", "LP520",
    "LP518", "LP53A", "LP53B", "275", "307", "202", "215", "225",
    "214", "273", "414", "418",
]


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

    # Extraemos diccionarios dinámicos calculados en el Módulo 1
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

    # 5. Servicio Rural JN (N y SN)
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
        ("1-4KMCSN2", True,  ["1SCSN","2SCSN","3SCSN","4SCSN","5SCSN","1SCSNLP","2SCSNLP","3SCSNLP","4SCSNLP","5SCSNLP","1-4KMCSN"]),
        ("1-4KMESN2", True,  ["1SESN","2SESN","3SESN","4SESN","5SESN","1SESNLP","2SESNLP","3SESNLP","4SESNLP","5SESNLP","1-4KMESN","5KPCSN","6KPCSN","7KPCSN","8KPCSN","9KPCSN"]),
        ("1-4KMEASN2",True,  ["1SEASN","2SEASN","3SEASN","4SEASN","5SEASN","1-4KMEASN","5KPCSN","6KPCSN","7KPCSN","8KPCSN","9KPCSN","5KPESN","6KPESN","7KPESN","8KPESN","9KPESN"] + columnas_snlp_all),
    ]
    for k_puente, es_sn, excl_cols in puente_specs:
        li, ls = d_jn[k_puente]
        cond_sn = (sn == 1) if es_sn else (sn != 1)
        _df2_[k_puente] = np.where(
            (t >= li - 0.5) & (t <= ls - 0.5) & (p == 0) & cond_sn
            & (_df2_[excl_cols].sum(axis=1) == 0)
            & (_df2_["GRUPO_TARIFARIO"] != "DF")
            & (_df2_[columnas_srn_srsn].sum(axis=1) == 0),
            1, 0,
        )

    # Consolidación de TS, Nominalización y Sección
    _df2_["Filtro1-4KMCN"]   = np.where((ts2 == "C")  & (_df2_[["1SEN","2SEN","3SEN","4SEN","5SEN","1SEAN","2SEAN","3SEAN","4SEAN","5SEAN"]].sum(axis=1) != 0) & (lp == 0) & (_df2_["1-4KMCN2"] == 1), 4, 0)
    _df2_["Filtro1-4KMEN"]   = np.where((ts2 == "E")  & (_df2_[["1SEAN","2SEAN","3SEAN","4SEAN","5SEAN"]].sum(axis=1) != 0) & (lp == 0) & (_df2_["1-4KMEN2"] == 1), 4, 0)
    _df2_["Filtro1-4KMEAN"]  = np.where((ts2 == "EA") & (lp == 0) & (_df2_["1-4KMEAN2"] == 1), 4, 0)
    _df2_["Filtro1-4KMCSN"]  = np.where((ts2 == "C")  & (_df2_[["1SESN","2SESN","3SESN","4SESN","5SESN","1SEASN","2SEASN","3SEASN","4SEASN","5SEASN"]].sum(axis=1) != 0) & (lp == 0) & (_df2_["1-4KMCSN2"] == 1), 4, 0)
    _df2_["Filtro1-4KMESN"]  = np.where((ts2 == "E")  & (_df2_[["1SEASN","2SEASN","3SEASN","4SEASN","5SEASN"]].sum(axis=1) != 0) & (lp == 0) & (_df2_["1-4KMESN2"] == 1), 4, 0)
    _df2_["Filtro1-4KMEASN"] = np.where((ts2 == "EA") & (lp == 0) & (_df2_["1-4KMEASN2"] == 1), 4, 0)

    _df2_["seccionada_correcta_1"] = np.select([(_df2_["1-4KMCN2"] == 1) & (_df2_["Filtro1-4KMCN"] != 4) & ((_df2_[f"{i}SEN"] == 1) | (_df2_[f"{i}SENLP"] == 1)) for i in range(1, 6)], [1,2,3,4,5], default=0)
    _df2_["seccionada_correcta_3"] = np.select([(_df2_["1-4KMCSN2"] == 1) & (_df2_["Filtro1-4KMCSN"] != 4) & ((_df2_[f"{i}SESN"] == 1) | (_df2_[f"{i}SESNLP"] == 1)) for i in range(1, 6)], [1,2,3,4,5], default=0)
    _df2_["seccionada_correcta_2"] = np.select([(_df2_["1-4KMEN2"] == 1) & (_df2_["Filtro1-4KMEN"] != 4) & (_df2_[f"{i}SEAN"] == 1) for i in range(1, 6)], [1,2,3,4,5], default=0)
    _df2_["seccionada_correcta_4"] = np.select([(_df2_["1-4KMESN2"] == 1) & (_df2_["Filtro1-4KMESN"] != 4) & (_df2_[f"{i}SEASN"] == 1) for i in range(1, 6)], [1,2,3,4,5], default=0)

    _df2_["sec_c"]  = ((_df2_[["1SCN","2SCN","3SCN","4SCN","5SCN","1SCSN","2SCSN","3SCSN","4SCSN","5SCSN","1-4KMCN","1-4KMCSN","1SCNLP","2SCNLP","3SCNLP","4SCNLP","5SCNLP","1SCSNLP","2SCSNLP","3SCSNLP","4SCSNLP","5SCSNLP"]].sum(axis=1) > 0)).astype(int)
    _df2_["sec_e"]  = ((_df2_[["1SEN","2SEN","3SEN","4SEN","5SEN","1SESN","2SESN","3SESN","4SESN","5SESN","1-4KMEN","1-4KMESN","1SENLP","2SENLP","3SENLP","4SENLP","5SENLP","1SESNLP","2SESNLP","3SESNLP","4SESNLP","5SESNLP"]].sum(axis=1) > 0)).astype(int)
    _df2_["sec_ea"] = ((_df2_[["1SEAN","2SEAN","3SEAN","4SEAN","5SEAN","1SEASN","2SEASN","3SEASN","4SEASN","5SEASN","1-4KMEAN","1-4KMEASN"]].sum(axis=1) > 0)).astype(int)

    _df2_["km&p_c"]  = ((_df2_[["5KPCN","6KPCN","7KPCN","8KPCN","9KPCN","5KPCSN","6KPCSN","7KPCSN","8KPCSN","9KPCSN","1-4KMCN2","1-4KMCSN2"]].sum(axis=1) > 0)).astype(int)
    _df2_["km&p_e"]  = ((_df2_[["5KPEN","6KPEN","7KPEN","8KPEN","9KPEN","5KPESN","6KPESN","7KPESN","8KPESN","9KPESN","1-4KMEN2","1-4KMESN2"]].sum(axis=1) > 0)).astype(int)
    _df2_["km&p_ea"] = ((_df2_[["5KPEAN","6KPEAN","7KPEAN","8KPEAN","9KPEAN","5KPEASN","6KPEASN","7KPEASN","8KPEASN","9KPEASN","1-4KMEAN2","1-4KMEASN2"]].sum(axis=1) > 0)).astype(int)

    _df2_["compilado_ts"] = np.select(
        [
            ((_df2_[["km&p_c", "km&p_e", "km&p_ea"]] == 1).any(axis=1)) & (_df2_[["seccionada_correcta_1", "seccionada_correcta_2", "seccionada_correcta_3", "seccionada_correcta_4"]].sum(axis=1) == 0),
            _df2_["sec_c"] == 1,
            _df2_["sec_e"] == 1,
            _df2_["sec_ea"] == 1,
            _df2_["PASES"] == 1,
            _df2_[["sec_c", "sec_e", "sec_ea", "km&p_c", "km&p_e", "km&p_ea"]].sum(axis=1) == 0,
        ],
        [_df2_["TipoServicio2"], "C", "E", "EA", _df2_["TipoServicio2"], _df2_["TipoServicio2"]],
        default="S/D",
    )

    cols_norm_n = (
        ["1SCN","2SCN","3SCN","4SCN","5SCN","1SEN","2SEN","3SEN","4SEN","5SEN","1SEAN","2SEAN","3SEAN","4SEAN","5SEAN",
         "1-4KMCN","1-4KMEN","1-4KMEAN","1SCNLP","2SCNLP","3SCNLP","4SCNLP","5SCNLP","1SENLP","2SENLP","3SENLP","4SENLP","5SENLP",
         "5KPCN","6KPCN","7KPCN","8KPCN","9KPCN","5KPEN","6KPEN","7KPEN","8KPEN","9KPEN","5KPEAN","6KPEAN","7KPEAN","8KPEAN","9KPEAN",
         "1SRN","2SRN","3SRN","4SRN","5SRN","1-4KMCN2","1-4KMEN2","1-4KMEAN2"]
    )
    _df2_["norm_por_Tarifa"] = np.where(
        _df2_[cols_norm_n].sum(axis=1) > 0, "N",
        np.where(_df2_["FILTRO_1"] == 1, "Tarifa Vieja", np.where(_df2_["PASES"] == 1, "N", "SN")),
    )

    filtros_14 = ["Filtro1-4KMCN", "Filtro1-4KMEN", "Filtro1-4KMEAN", "Filtro1-4KMCSN", "Filtro1-4KMESN", "Filtro1-4KMEASN"]
    _df2_["TARIFA_s"] = np.where(
        ((_df2_[["1SCN","2SCN","3SCN","4SCN","5SCN","1SEN","2SEN","3SEN","4SEN","5SEN","1SEAN","2SEAN","3SEAN","4SEAN","5SEAN","1SCSN","2SCSN","3SCSN","4SCSN","5SCSN","1SESN","2SESN","3SESN","4SESN","5SESN","1SEASN","2SEASN","3SEASN","4SEASN","5SEASN"] + columnas_snlp_all].sum(axis=1) > 0))
        & (_df2_[filtros_14].sum(axis=1) == 0)
        & (((_df2_["compilado_ts"] == "C") & (_df2_["sec_c"] == 1)) | ((_df2_["compilado_ts"] == "E") & (_df2_["sec_e"] == 1)) | ((_df2_["compilado_ts"] == "EA") & (_df2_["sec_ea"] == 1)))
        & (_df2_[columnas_srn_srsn].sum(axis=1) == 0),
        1, 0,
    )
    _df2_["TARIFA_km"] = np.where(
        (_df2_[["1-4KMCN","1-4KMEN","1-4KMEAN","1-4KMCSN","1-4KMESN","1-4KMEASN","1-4KMCN2","1-4KMEN2","1-4KMEAN2","1-4KMCSN2","1-4KMESN2","1-4KMEASN2"]].sum(axis=1) > 0)
        & (_df2_[["seccionada_correcta_1","seccionada_correcta_3","seccionada_correcta_2","seccionada_correcta_4"]].sum(axis=1) == 0),
        1, 0,
    )
    _df2_["TARIFA_kp"] = (_df2_[["5KPCN","6KPCN","7KPCN","8KPCN","9KPCN","5KPEN","6KPEN","7KPEN","8KPEN","9KPEN","5KPEAN","6KPEAN","7KPEAN","8KPEAN","9KPEAN","5KPCSN","6KPCSN","7KPCSN","8KPCSN","9KPCSN","5KPESN","6KPESN","7KPESN","8KPESN","9KPESN","5KPEASN","6KPEASN","7KPEASN","8KPEASN","9KPEASN"]].sum(axis=1) > 0).astype(int)
    _df2_["TARIFA_PASE"] = (_df2_["PASES"] == 1).astype(int)
    _df2_["TARIFA_sr"] = (_df2_[columnas_srn_srsn].sum(axis=1) > 0).astype(int)

    _df2_["compilado_tt"] = np.select(
        [_df2_["TARIFA_s"] != 0, _df2_["TARIFA_km"] != 0, _df2_["TARIFA_kp"] != 0, _df2_["TARIFA_PASE"] != 0, _df2_["TARIFA_sr"] != 0,
         _df2_[["seccionada_correcta_1","seccionada_correcta_2","seccionada_correcta_3","seccionada_correcta_4"]].sum(axis=1) != 0],
        ["S", "KM", "KP", "P", "SR", "S"], default="S/D",
    )

    sin_filtro_14 = (_df2_[filtros_14] != 4).all(axis=1)
    for i in range(1, 6):
        cols_i = [f"{i}SCN", f"{i}SCSN", f"{i}SEN", f"{i}SESN", f"{i}SEAN", f"{i}SEASN", f"{i}SCNLP", f"{i}SCSNLP", f"{i}SESNLP", f"{i}SENLP", f"{i}SRN", f"{i}SRSN"]
        _df2_[f"sec_{i}"] = np.where((_df2_[cols_i].sum(axis=1) > 0) & sin_filtro_14, i, 0)

    _df2_["seccionadas_final"] = np.where(_df2_["PASES"] == 1, 1, _df2_[["sec_1","sec_2","sec_3","sec_4","sec_5"]].sum(axis=1))
    _df2_["sec_1_4"] = np.where(
        (_df2_[["1-4KMCN","1-4KMEN","1-4KMEAN","1-4KMCSN","1-4KMESN","1-4KMEASN"]].sum(axis=1) > 0)
        | ((_df2_[["1-4KMCN2","1-4KMEN2","1-4KMEAN2","1-4KMCSN2","1-4KMESN2","1-4KMEASN2"]].sum(axis=1) > 0)
           & (_df2_[["seccionada_correcta_1","seccionada_correcta_2","seccionada_correcta_3","seccionada_correcta_4"]].eq(0).all(axis=1))),
        4, 0,
    )

    _df2_["kilometricas_por_TS"] = np.select(
        [
            (_df2_["TipoServicio"] == "C") & (_df2_["sin_nominalizar"] == 0),
            (_df2_["TipoServicio"] == "E") & (_df2_["sin_nominalizar"] == 0),
            (_df2_["TipoServicio"] == "EA") & (_df2_["sin_nominalizar"] == 0),
            (_df2_["TipoServicio"] == "C") & (_df2_["sin_nominalizar"] == 1),
            (_df2_["TipoServicio"] == "E") & (_df2_["sin_nominalizar"] == 1),
            (_df2_["TipoServicio"] == "EA") & (_df2_["sin_nominalizar"] == 1),
        ],
        [
            _df2_[["5KPCN","6KPCN","7KPCN","8KPCN","9KPCN"]].replace(0, np.nan).min(axis=1).fillna(0),
            _df2_[["5KPEN","6KPEN","7KPEN","8KPEN","9KPEN"]].replace(0, np.nan).min(axis=1).fillna(0),
            _df2_[["5KPEAN","6KPEAN","7KPEAN","8KPEAN","9KPEAN"]].replace(0, np.nan).min(axis=1).fillna(0),
            _df2_[["5KPCSN","6KPCSN","7KPCSN","8KPCSN","9KPCSN"]].replace(0, np.nan).min(axis=1).fillna(0),
            _df2_[["5KPESN","6KPESN","7KPESN","8KPESN","9KPESN"]].replace(0, np.nan).min(axis=1).fillna(0),
            _df2_[["5KPEASN","6KPEASN","7KPEASN","8KPEASN","9KPEASN"]].replace(0, np.nan).min(axis=1).fillna(0),
        ],
        default=0,
    )

    _df2_["compilado_seccion"] = np.select(
        [_df2_["compilado_tt"] == "S", _df2_["compilado_tt"] == "P", _df2_["compilado_tt"] == "KM", _df2_["compilado_tt"] == "KP", _df2_["compilado_tt"] == "SR"],
        [_df2_["seccionadas_final"], 1, _df2_["sec_1_4"], _df2_["kilometricas_por_TS"], _df2_["seccionadas_final"]],
        default=0,
    )
    _df2_["final_seccion"] = np.where((_df2_["GRUPO_TARIFARIO"] == "SGII") & (_df2_["compilado_seccion"].isin([1, 2, 3])), 4, _df2_["compilado_seccion"])

    # Cruce Reso 80 con Energía numérica (1=GNC, 2=E, 3=GO)
    _df2_["Año"] = cfg["ANIO"]
    _df2_["Resolucion"] = cfg["RESOLUCION"]
    _energia_num = pd.to_numeric(_df2_["ENERGIA"], errors="coerce")
    _sin_energia = ~_energia_num.isin([1, 2, 3])
    _df2_["ENERGIA_COD"] = _energia_num.where(~_sin_energia, 3).astype(int).astype(str)

    _df2_["CONCAT_MACHEO2"] = (
        _df2_["Año"].astype(str) + _df2_["Resolucion"] + _df2_["final_seccion"].astype(int).astype(str)
        + _df2_["GRUPO_TARIFARIO"].astype(str) + _df2_["compilado_ts"].astype(str)
        + _df2_["norm_por_Tarifa"].astype(str) + _df2_["ENERGIA_COD"]
    )
    _df2_["CONCAT_MACHEO3"] = (
        _df2_["Año"].astype(str) + _df2_["Resolucion"] + _df2_["final_seccion"].astype(int).astype(str)
        + _df2_["GRUPO_TARIFARIO"].astype(str) + _df2_["ID_LINEA"].astype(str)
        + _df2_["compilado_ts"].astype(str) + _df2_["norm_por_Tarifa"].astype(str) + _df2_["ENERGIA_COD"]
    )

    _ttr1 = ttr_reso.dropna(subset=["CONCAT"]).copy()
    if "MES" in _ttr1.columns:
        _ttr1 = _ttr1[_ttr1["MES"].astype(str).str.strip() == cfg["MES_NOMENCLADOR"]]
    _ttr1 = _ttr1[["CONCAT", "TTR E.C."]].rename(columns={"CONCAT": "KEY_TTR", "TTR E.C.": "TARIFA BASE ITG TRSUBE"})

    _df2_ = _df2_.merge(_ttr1, how="left", left_on="CONCAT_MACHEO2", right_on="KEY_TTR", validate="m:1")
    _df2_["MATCH_TTR"] = _df2_["KEY_TTR"].notna()
    _df2_["TARIFA BASE ITG TRSUBE"] = pd.to_numeric(_df2_["TARIFA BASE ITG TRSUBE"], errors="coerce").fillna(0)
    _df2_.drop(columns="KEY_TTR", inplace=True)

    _ttr2 = ttr_sgii.dropna(subset=["CONCAT"]).copy()
    if "MES" in _ttr2.columns:
        _ttr2 = _ttr2[_ttr2["MES"].astype(str).str.strip() == cfg["MES_NOMENCLADOR"]]
    _ttr2 = _ttr2[["CONCAT", "TTR"]].rename(columns={"CONCAT": "KEY_SGII", "TTR": "TARIFA BASE ITG TRSUBE2"})

    _df2_ = _df2_.merge(_ttr2, how="left", left_on="CONCAT_MACHEO3", right_on="KEY_SGII", validate="m:1")
    _df2_["MATCH_SGII"] = _df2_["KEY_SGII"].notna()
    _df2_["TARIFA BASE ITG TRSUBE2"] = pd.to_numeric(_df2_["TARIFA BASE ITG TRSUBE2"], errors="coerce").fillna(0)
    _df2_.drop(columns="KEY_SGII", inplace=True)

    _df2_["TARIFA BASE ITG TRSUBE_FINAL"] = np.where(
        _df2_["TARIFA BASE ITG TRSUBE2"] == 0,
        _df2_["TARIFA BASE ITG TRSUBE"],
        _df2_["TARIFA BASE ITG TRSUBE2"],
    )
    _df2_["Recaudacion_TRSUBE"] = _df2_["TARIFA BASE ITG TRSUBE_FINAL"] * _df2_["USOS"]

    # Planilla Web (Usos Demanda)
    cols_web = ["ID_LINEA", "LINEA_SILAS_DNGFF", "CONTRATO", "DEBITADO", "TARIFA", "ENERGIA", "USOS", "TARIFA BASE ITG TRSUBE_FINAL"]
    df_web = _df2_[cols_web].merge(
        nom_gt[["ID_LINEA", "CUIT CON GUION", "RAZON_SOCIAL", "PROVINCIA", "MUNICIPIO", "GT"]],
        how="left", on="ID_LINEA",
    ).drop(columns="ID_LINEA")

    df_web.rename(columns={
        "LINEA_SILAS_DNGFF": "LineaSILAS", "RAZON_SOCIAL": "Razon Social", "CONTRATO": "ContratoNS",
        "DEBITADO": "TarifaDebitada", "TARIFA": "TarifaBaseIntegracion", "ENERGIA": "Energia",
        "USOS": "CantidadBoletos", "CUIT CON GUION": "CUIT",
    }, inplace=True)

    orden_web = [
        "PROVINCIA", "MUNICIPIO", "CUIT", "Razon Social", "LineaSILAS",
        "GT", "ContratoNS", "TarifaDebitada", "TarifaBaseIntegracion",
        "Energia", "CantidadBoletos", "TARIFA BASE ITG TRSUBE_FINAL",
    ]
    return _df2_, df_web[orden_web]


def render():
    st.subheader("3. Rama A: Clasificación Tarifaria, Cruce Reso 80 y Planilla Web")

    if not st.session_state["tarifas_calculadas"] or not st.session_state["bases_cargadas"]:
        st.info("⚠️ Completá primero el **Módulo 1 (Motor de Tarifas)** y el **Módulo 2 (Ingesta de Bases)**.")
        return

    if st.button("⚙️ Ejecutar Matcheo TTR y Generar Planilla Web", type="primary", use_container_width=True):
        with st.spinner("Ejecutando clasificación vectorizada y cruce con Nomenclador Reso 80..."):
            df_macheo, df_web = _ejecutar_matcheo_ttr(
                st.session_state["df_dggi_dom"],
                st.session_state["nom_ts"],
                st.session_state["nom_gt"],
                st.session_state["ttr_reso"],
                st.session_state["ttr_sgii"],
                st.session_state["diccionarios_ttr"],
                st.session_state["cfg"],
            )
            st.session_state["df_ttr_procesado"] = df_macheo
            st.session_state["df_web_procesado"] = df_web

    if st.session_state["df_ttr_procesado"] is not None:
        df_m = st.session_state["df_ttr_procesado"]
        df_w = st.session_state["df_web_procesado"]
        cfg = st.session_state["cfg"]

        no_match_sgi = df_m[(~df_m["MATCH_TTR"]) & (df_m["GRUPO_TARIFARIO"] != "SGII")]
        no_match_sgii = df_m[(df_m["GRUPO_TARIFARIO"] == "SGII") & (~df_m["MATCH_SGII"])]

        c1, c2, c3 = st.columns(3)
        c1.metric("Total Usos TTR Procesados", f"{df_m['USOS'].sum():,.0f}".replace(",", "."))
        c2.metric("Usos SGI/SGIKM sin Match", f"{no_match_sgi['USOS'].sum():,.0f}".replace(",", "."))
        c3.metric("Usos SGII sin Match", f"{no_match_sgii['USOS'].sum():,.0f}".replace(",", "."))

        if len(no_match_sgi) > 0:
            with st.expander("🔍 Ver detalle SGI / SGIKM sin match en Nomenclador"):
                st.dataframe(
                    no_match_sgi.groupby(["GRUPO_TARIFARIO", "norm_por_Tarifa", "compilado_ts", "final_seccion", "ENERGIA_COD"])["USOS"]
                    .sum().sort_values(ascending=False).reset_index(),
                    use_container_width=True,
                )

        if len(no_match_sgii) > 0:
            with st.expander("🔍 Ver detalle SGII sin match por línea"):
                st.dataframe(
                    no_match_sgii.groupby(["ID_LINEA", "LINEA_SILAS_DNGFF", "CONCAT_MACHEO3"])["USOS"]
                    .sum().sort_values(ascending=False).reset_index(),
                    use_container_width=True,
                )

        st.divider()
        d1, d2 = st.columns(2)
        with d1:
            buf_web = io.BytesIO()
            df_w.to_excel(buf_web, index=False, engine="openpyxl")
            st.download_button(
                label=f"⬇️ Descargar Usos Demanda {cfg['MES_ETIQUETA']}.xlsx",
                data=buf_web.getvalue(),
                file_name=f"Usos Demanda {cfg['MES_ETIQUETA']}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
            )
        with d2:
            buf_mac = io.BytesIO()
            df_m.to_excel(buf_mac, index=False, engine="openpyxl")
            st.download_button(
                label=f"⬇️ Descargar macheo_ttr_{cfg['MES_ETIQUETA']}.xlsx",
                data=buf_mac.getvalue(),
                file_name=f"macheo_ttr_{cfg['MES_ETIQUETA']}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
            )
