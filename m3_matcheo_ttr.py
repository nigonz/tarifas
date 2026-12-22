import gc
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


@st.cache_data(show_spinner="Leyendo planilla de resoluciones...")
def _leer_excel_cacheado(file_bytes: bytes, sheet_name: str) -> pd.DataFrame:
    return pd.read_excel(io.BytesIO(file_bytes), sheet_name=sheet_name, engine="openpyxl")


def _df_a_parquet_bytes(df: pd.DataFrame) -> bytes:
    buf = io.BytesIO()
    df.to_parquet(buf, engine="pyarrow", index=False)
    return buf.getvalue()


def _df_a_excel_bytes_liviano(df: pd.DataFrame, sheet_name: str = "Macheo_TTR") -> bytes:
    buf = io.BytesIO()
    with pd.ExcelWriter(
        buf,
        engine="xlsxwriter",
        engine_kwargs={"options": {"constant_memory": True}},
    ) as writer:
        df.to_excel(writer, index=False, sheet_name=sheet_name)
    return buf.getvalue()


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
    _df2_["seccionada_correcta_4"] = np.select([(_df2_["1-4KMESN2"] == 1) & (_df2_["Filtro1-4KMESN"] != 4) & ((_df2_[f"{i}SEASN"] == 1)) for i in range(1, 6)], [1,2,3,4,5], default=0)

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

    _df2_["SubSeccion"] = None
    bandas_subseccion = [
        ("CN", "C", 0),
        ("EN", "E", 0),
        ("EAN", "EA", 0),
        ("CSN", "C", 1),
        ("ESN", "E", 1),
        ("EASN", "EA", 1),
    ]
    for cod, tipo, sin_nominalizar in bandas_subseccion:
        for sec in range(5, 10):
            li, ls = d_jn[f"{sec}KP{cod}"]
            sub_limites = np.linspace(li, ls, 4)
            for i in range(3):
                mask = (
                    (_df2_["TARIFA"] >= sub_limites[i] - 0.5)
                    & (_df2_["TARIFA"] < sub_limites[i + 1] - 0.5)
                    & (_df2_["PASES"] == 0)
                    & (_df2_["sin_nominalizar"] == sin_nominalizar)
                    & (_df2_["TipoServicio2"] == tipo)
                )
                _df2_.loc[mask, "SubSeccion"] = f"{sec}-{i + 1}"

    sub_seccion_vacia = _df2_["SubSeccion"].isna()
    _df2_.loc[sub_seccion_vacia, "SubSeccion"] = (
        _df2_.loc[sub_seccion_vacia, "final_seccion"].astype(int).astype(str)
    )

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
    st.subheader("3. Clasificación Tarifaria, Cruce Reso 80 y Planilla Web")

    if not st.session_state["tarifas_calculadas"] or not st.session_state["bases_cargadas"]:
        st.info("⚠️ Completá primero el **Módulo 1 (Motor de Tarifas)** y el **Módulo 2 (Preproceso Madre / Ingesta)**.")
        return

    f_ttr_reso = st.file_uploader(
        "📄 TTR Teórica Resoluciones (04. TTR TEORICA RESOLUCIONES...xlsx — Hojas 'TTR' y 'SGII')",
        type=["xlsx"],
        key="up_ttr_reso_m3",
    )
    if f_ttr_reso is not None:
        raw_bytes = f_ttr_reso.getvalue()
        st.session_state["ttr_reso"] = _leer_excel_cacheado(raw_bytes, sheet_name="TTR")
        st.session_state["ttr_sgii"] = _leer_excel_cacheado(raw_bytes, sheet_name="SGII")

    tiene_reso = (st.session_state.get("ttr_reso") is not None) and (st.session_state.get("ttr_sgii") is not None)

    if st.button("Ejecutar clasificación TTR y generar planilla", type="primary", disabled=not tiene_reso, width="stretch"):
        try:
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
                # Resetea el Excel bajo demanda cuando hay una nueva corrida
                st.session_state.pop("m3_excel_depurado", None)

                COLS_UTILES_M3 = [
                    "LINEA_SILAS_DNGFF", "ID_LINEA", "RAMAL", "PROVINCIA",
                    "MUNICIPIO", "GRUPO_TARIFARIO", "DOMINIO", "ENERGIA",
                    "ENERGIA_TXT", "ENERGIA_COD", "CONTRATO", "TARIFA", "DEBITADO", "USOS",
                    "LaPlata", "TipoServicio", "compilado_ts", "compilado_tt",
                    "compilado_seccion", "final_seccion", "SubSeccion",
                    "sin_nominalizar", "PASES", "FILTRO_1", "norm_por_Tarifa",
                    "Año", "Resolucion", "TARIFA BASE ITG TRSUBE_FINAL",
                    "TARIFA BASE ITG TRSUBE_FINAL_NL", "Recaudacion_TRSUBE",
                    "Recaudacion_TRSUBE_NL", "CONCAT_MACHEO2", "CONCAT_MACHEO3",
                ]
                cols_existentes = [c for c in COLS_UTILES_M3 if c in df_macheo.columns]
                st.session_state["df_ttr_depurado"] = df_macheo[cols_existentes].copy()
                gc.collect()
        except Exception as e:
            st.error(f"❌ Error en el matcheo TTR: {e}")

    if st.session_state.get("df_ttr_procesado") is not None:
        df_m = st.session_state["df_ttr_procesado"]
        df_w = st.session_state["df_web_procesado"]
        cfg = st.session_state["cfg"]

        no_match_sgi = df_m[(~df_m["MATCH_TTR"]) & (df_m["GRUPO_TARIFARIO"] != "SGII")]
        no_match_sgii = df_m[(df_m["GRUPO_TARIFARIO"] == "SGII") & (~df_m["MATCH_SGII"])]

        tot_usos = df_m["USOS"].sum()
        tot_rec = df_m["Recaudacion_TRSUBE"].sum()
        tot_lineas = df_m["ID_LINEA"].nunique()
        tot_ramales = df_m["RAMAL"].nunique()
        tot_dominios = df_m["DOMINIO"].dropna().nunique()

        st.divider()
        k1, k2, k3, k4, k5 = st.columns([1.1, 1.75, 0.9, 0.9, 1.05])
        k1.metric("Total Usos TTR", fmt_int(tot_usos))
        k2.metric("Recaudación TTR", fmt_ars(tot_rec))
        k3.metric("Líneas Únicas", fmt_int(tot_lineas))
        k4.metric("Ramales Únicos", fmt_int(tot_ramales))
        k5.metric("Dominios Únicos", fmt_int(tot_dominios))

        st.markdown("#### 📊 Resumen por Grupo Tarifario (SGI / SGII / SGIKM)")
        df_m["_usos_sin_match"] = np.where(
            ((df_m["GRUPO_TARIFARIO"] != "SGII") & (~df_m["MATCH_TTR"]))
            | ((df_m["GRUPO_TARIFARIO"] == "SGII") & (~df_m["MATCH_SGII"])),
            df_m["USOS"],
            0,
        )

        res_gt = (
            df_m.groupby("GRUPO_TARIFARIO", as_index=False)
            .agg(
                Usos=("USOS", "sum"),
                Lineas=("ID_LINEA", "nunique"),
                Ramales=("RAMAL", "nunique"),
                Dominios=("DOMINIO", "nunique"),
                Recaudacion_TTR=("Recaudacion_TRSUBE", "sum"),
                Usos_Sin_Match=("_usos_sin_match", "sum"),
            )
            .sort_values("Usos", ascending=False)
        )
        res_gt["Part_%"] = np.where(tot_usos > 0, (res_gt["Usos"] / tot_usos * 100).round(2), 0.0)
        res_gt["Tarifa_Media_TTR"] = np.where(res_gt["Usos"] > 0, (res_gt["Recaudacion_TTR"] / res_gt["Usos"]).round(2), 0.0)

        fila_total = pd.DataFrame([{
            "GRUPO_TARIFARIO": "TOTAL GENERAL",
            "Usos": tot_usos,
            "Part_%": 100.0,
            "Lineas": tot_lineas,
            "Ramales": tot_ramales,
            "Dominios": tot_dominios,
            "Recaudacion_TTR": tot_rec,
            "Tarifa_Media_TTR": round(tot_rec / tot_usos, 2) if tot_usos > 0 else 0.0,
            "Usos_Sin_Match": res_gt["Usos_Sin_Match"].sum(),
        }])

        res_gt = pd.concat([res_gt, fila_total], ignore_index=True)
        res_gt_fmt = pd.DataFrame({
            "Grupo Tarifario": res_gt["GRUPO_TARIFARIO"],
            "Usos": res_gt["Usos"].map(fmt_int),
            "% Usos": res_gt["Part_%"].map(lambda x: f"{x:.2f}%"),
            "Líneas": res_gt["Lineas"].map(fmt_int),
            "Ramales": res_gt["Ramales"].map(fmt_int),
            "Dominios Únicos": res_gt["Dominios"].map(fmt_int),
            "Recaudación TTR": res_gt["Recaudacion_TTR"].map(fmt_ars),
            "TTR Media": res_gt["Tarifa_Media_TTR"].map(fmt_ars),
            "Usos s/ Match": res_gt["Usos_Sin_Match"].map(fmt_int),
        })
        st.dataframe(res_gt_fmt, width="stretch", hide_index=True)

        st.markdown("#### 🛡️ Controles de Auditoría TTR & Planilla Web")
        c1, c2 = st.columns(2)
        c1.metric("Registros Planilla Web", fmt_int(len(df_w)))
        c2.metric("Cantidad de Usos", fmt_int(df_w["CantidadBoletos"].sum()))

        with st.expander("⚡ Apertura por Tipo de Energía (1=GNC | 2=Eléctrico | 3=Gasoil)"):
            mapa_ener = {"1": "1 - GNC", "2": "2 - Eléctrico", "3": "3 - Gasoil (GO)"}
            res_ener = (
                df_m.assign(Energia_Desc=df_m["ENERGIA_COD"].map(mapa_ener).fillna(df_m["ENERGIA_COD"]))
                .groupby("Energia_Desc", as_index=False)
                .agg(
                    Dominios=("DOMINIO", "nunique"),
                    Usos=("USOS", "sum"),
                    Recaudacion_TTR=("Recaudacion_TRSUBE", "sum"),
                )
            )
            res_ener["Dominios"] = res_ener["Dominios"].map(fmt_int)
            res_ener["Usos"] = res_ener["Usos"].map(fmt_int)
            res_ener["Recaudacion_TTR"] = res_ener["Recaudacion_TTR"].map(fmt_ars)
            st.dataframe(res_ener, width="stretch", hide_index=True)

        if len(no_match_sgi) > 0:
            with st.expander(f"🔍 Tarifas sin matchear — SGI / SGIKM ({fmt_int(no_match_sgi['USOS'].sum())} usos)"):
                st.dataframe(
                    no_match_sgi.groupby(["GRUPO_TARIFARIO", "norm_por_Tarifa", "compilado_ts", "final_seccion", "ENERGIA_COD"])["USOS"]
                    .sum().sort_values(ascending=False).reset_index(),
                    width="stretch",
                )

        if len(no_match_sgii) > 0:
            with st.expander(f"🔍 Ver detalle SGII sin match por línea ({fmt_int(no_match_sgii['USOS'].sum())} usos)"):
                st.dataframe(
                    no_match_sgii.groupby(["ID_LINEA", "LINEA_SILAS_DNGFF", "CONCAT_MACHEO3"])["USOS"]
                    .sum().sort_values(ascending=False).reset_index(),
                    width="stretch",
                )

        df_m.drop(columns=["_usos_sin_match"], inplace=True, errors="ignore")

        st.divider()
        st.markdown("#### 📥 Descargas")
        d1, d2 = st.columns(2)
        with d1:
            buf_web = io.BytesIO()
            df_w.to_excel(buf_web, index=False, engine="openpyxl")
            st.download_button(
                label=f"⬇️ Descargar Usos Demanda {cfg['MES_ETIQUETA']}.xlsx",
                data=buf_web.getvalue(),
                file_name=f"Usos Demanda {cfg['MES_ETIQUETA']}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                width="stretch",
            )
        with d2:
            df_dep = st.session_state.get("df_ttr_depurado", df_m)
            pq_bytes = _df_a_parquet_bytes(df_dep)
            st.download_button(
                label=f"⬇️ Descargar macheo_ttr_{cfg['MES_ETIQUETA']}.parquet",
                data=pq_bytes,
                file_name=f"macheo_ttr_{cfg['MES_ETIQUETA']}.parquet",
                mime="application/octet-stream",
                width="stretch",
            )

        # Conversión bajo demanda Parquet/Depurado -> Excel liviano (no corre al cargar la página)
        with st.expander("🧾 Convertir Macheo TTR a Excel (.xlsx) — Bajo demanda"):
            st.caption(
                "Para evitar caídas de memoria en Streamlit Cloud, el Excel se genera únicamente "
                "cuando hacés clic en el botón (usando solo las columnas útiles con xlsxwriter en modo liviano)."
            )
            if st.button("⚙️ Generar Excel macheo_ttr (.xlsx)", key="btn_gen_xls_m3", width="stretch"):
                with st.spinner("Generando Excel liviano de macheo_ttr..."):
                    df_dep = st.session_state.get("df_ttr_depurado", df_m)
                    st.session_state["m3_excel_depurado"] = _df_a_excel_bytes_liviano(df_dep, sheet_name="Macheo_TTR")
                    gc.collect()

            if st.session_state.get("m3_excel_depurado") is not None:
                st.download_button(
                    label=f"⬇️ Descargar macheo_ttr_{cfg['MES_ETIQUETA']}.xlsx",
                    data=st.session_state["m3_excel_depurado"],
                    file_name=f"macheo_ttr_{cfg['MES_ETIQUETA']}.xlsx",
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    width="stretch",
                )
