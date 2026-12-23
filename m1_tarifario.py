import io
import pandas as pd
import streamlit as st

MULTIPLICADORES = [
    ("CN",   "COMUN",                 "C",  "N",  1.00),
    ("EN",   "EXPRESO",               "E",  "N",  1.25),
    ("EAN",  "EXPRESO POR AUTOPISTA", "EA", "N",  1.75),
    ("CSN",  "COMUN",                 "C",  "SN", 2.00),
    ("ESN",  "EXPRESO",               "E",  "SN", 2.50),
    ("EASN", "EXPRESO POR AUTOPISTA", "EA", "SN", 3.50),
]

BANDAS_KM_1_4 = ["0-3", "3-6", "6-12", "12-27"]

TRAMOS_KP = [
    (5, "27-45",  27,  45),
    (6, "45-60",  45,  60),
    (7, "60-75",  60,  75),
    (8, "75-90",  75,  90),
    (9, "90-150", 90, 150),
]

# Intervalos exactos de la planilla de control (INFERIOR, Intermedia_01, Intermedia_02, SUPERIOR)
INTERVALOS_CTRL_KP = [
    (5, 27, 33,  39,  45),
    (6, 45, 50,  55,  60),
    (7, 60, 65,  70,  75),
    (8, 75, 80,  85,  90),
    (9, 90, 110, 130, 150),
]

PUENTE_HISTORICO = [
    ("1-4KMCN",   "COMUN",   "C",  "45-60",  "N",  "1-4KMCN2"),
    ("1-4KMEN",   "COMUN",   "C",  "60-75",  "N",  "1-4KMCN2"),
    ("1-4KMEAN",  "COMUN",   "C",  "75-90",  "N",  "1-4KMCN2"),
    ("1-4KMCSN",  "COMUN",   "C",  "90-150", "SN", "1-4KMCSN2"),
    ("1-4KMESN",  "EXPRESO", "E",  "0-3",    "SN", "1-4KMESN2"),
    ("1-4KMEASN", "EXPRESO", "E",  "3-6",    "SN", "1-4KMESN2"),
]


def _generar_planilla_control_kp(kp_term, kp_km, dec):
    """Genera la tabla de control de kilométricas (Secciones 5 a 9) idéntica al Excel."""
    filas = []
    for sec, k_inf, k_i1, k_i2, k_sup in INTERVALOS_CTRL_KP:
        n_min = round(kp_term + k_inf * kp_km, dec)
        n_i1  = round(kp_term + k_i1 * kp_km, dec)
        n_i2  = round(kp_term + k_i2 * kp_km, dec)
        n_max = round(kp_term + k_sup * kp_km, dec)
        n_dif = round(n_max - n_min, dec)
        n_var = f"{(n_dif / n_min * 100):.2f}%" if n_min > 0 else "0.00%"

        sn_min = round(n_min * 2, dec)
        sn_i1  = round(n_i1 * 2, dec)
        sn_i2  = round(n_i2 * 2, dec)
        sn_max = round(n_max * 2, dec)
        sn_dif = round(sn_max - sn_min, dec)
        sn_var = f"{(sn_dif / sn_min * 100):.0f}%" if sn_min > 0 else "0%"

        filas.append({
            "SECCION": sec,
            "KM_INF": k_inf,
            "KM_INT_01": k_i1,
            "KM_INT_02": k_i2,
            "KM_SUP": k_sup,
            "NOM_MIN": n_min,
            "NOM_INT_01": n_i1,
            "NOM_INT_02": n_i2,
            "NOM_MAX": n_max,
            "NOM_DIF": n_dif,
            "NOM_VAR": n_var,
            "SN_MIN": sn_min,
            "SN_INT_01": sn_i1,
            "SN_INT_02": sn_i2,
            "SN_MAX": sn_max,
            "SN_DIF": sn_dif,
            "SN_VAR": sn_var,
        })
    return pd.DataFrame(filas)


def _generar_grilla_limpia(s_base, lp_base, km_min, kp_term, kp_km, sr_base, dec):
    filas = []

    # 1. Familia S (Secciones 1 a 5)
    for cod_ts, desc_ts, ts_corto, nom, mult in MULTIPLICADORES:
        for sec, val in enumerate(s_base, start=1):
            tar = round(val * mult, dec)
            filas.append({
                "CONCAT": f"{sec}S{cod_ts}",
                "TS_DESC": desc_ts,
                "TS": ts_corto,
                "Seccion": str(sec),
                "KM": BANDAS_KM_1_4[sec - 1] if sec <= 4 else "27-45",
                "Nominalizacion": nom,
                "TIPO_SECCION": "S",
                "LA_PLATA": "",
                "Limite_Inferior": tar,
                "Limite_Superior": tar,
            })

    # 2. Familia KM Mínimo (1-4KM)
    if km_min and km_min > 0:
        for cod_ts, desc_ts, ts_corto, nom, mult in MULTIPLICADORES:
            tar = round(km_min * mult, dec)
            for banda in BANDAS_KM_1_4:
                filas.append({
                    "CONCAT": f"1-4KM{cod_ts}",
                    "TS_DESC": desc_ts,
                    "TS": ts_corto,
                    "Seccion": "1-4",
                    "KM": banda,
                    "Nominalizacion": nom,
                    "TIPO_SECCION": "KM",
                    "LA_PLATA": "",
                    "Limite_Inferior": tar,
                    "Limite_Superior": tar,
                })

    # 3. Familia La Plata (1SCNLP..5SESNLP)
    if lp_base and any(v > 0 for v in lp_base):
        mult_lp = [
            ("CN",  "COMUN",   "C", "N",  1.00),
            ("EN",  "EXPRESO", "E", "N",  1.25),
            ("CSN", "COMUN",   "C", "SN", 2.00),
            ("ESN", "EXPRESO", "E", "SN", 2.50),
        ]
        for cod_ts, desc_ts, ts_corto, nom, mult in mult_lp:
            for sec, val in enumerate(lp_base, start=1):
                tar = round(val * mult, dec)
                filas.append({
                    "CONCAT": f"{sec}S{cod_ts}LP",
                    "TS_DESC": desc_ts,
                    "TS": ts_corto,
                    "Seccion": str(sec),
                    "KM": BANDAS_KM_1_4[sec - 1] if sec <= 4 else "27-45",
                    "Nominalizacion": nom,
                    "TIPO_SECCION": "S",
                    "LA_PLATA": "LP",
                    "Limite_Inferior": tar,
                    "Limite_Superior": tar,
                })

    # 4. Familia KP (Secciones 5 a 9)
    if kp_term and kp_term > 0 and kp_km and kp_km > 0:
        for cod_ts, desc_ts, ts_corto, nom, mult in MULTIPLICADORES:
            for sec, rango_km, km_ini, km_fin in TRAMOS_KP:
                inf = round((kp_term + km_ini * kp_km) * mult, dec)
                sup = round((kp_term + km_fin * kp_km) * mult, dec)
                filas.append({
                    "CONCAT": f"{sec}KP{cod_ts}",
                    "TS_DESC": desc_ts,
                    "TS": ts_corto,
                    "Seccion": str(sec),
                    "KM": rango_km,
                    "Nominalizacion": nom,
                    "TIPO_SECCION": "KP",
                    "LA_PLATA": "",
                    "Limite_Inferior": inf,
                    "Limite_Superior": sup,
                })

    # 5. Zona Puente (1-4KM...2)
    if km_min and km_min > 0 and kp_term and kp_term > 0:
        piso_kp = kp_term + 27 * kp_km
        for cod_ts, desc_ts, ts_corto, nom, mult in MULTIPLICADORES:
            inf = round(km_min * mult, dec)
            sup = round(piso_kp * mult, dec)
            filas.append({
                "CONCAT": f"1-4KM{cod_ts}2",
                "TS_DESC": desc_ts,
                "TS": ts_corto,
                "Seccion": "1-4",
                "KM": "Puente",
                "Nominalizacion": nom,
                "TIPO_SECCION": "KM",
                "LA_PLATA": "2",
                "Limite_Inferior": inf,
                "Limite_Superior": sup,
            })

    # 6. Servicio Semi Rápido (SRN y SRSN)
    if sr_base and any(v > 0 for v in sr_base):
        for cod_sr, nom, mult in [("SRN", "N", 1.0), ("SRSN", "SN", 1.5)]:
            for sec, val in enumerate(sr_base, start=1):
                tar = round(val * mult, dec)
                filas.append({
                    "CONCAT": f"{sec}{cod_sr}",
                    "TS_DESC": "SEMI RAPIDO",
                    "TS": "SR",
                    "Seccion": str(sec),
                    "KM": BANDAS_KM_1_4[sec - 1] if sec <= 4 else "27-45",
                    "Nominalizacion": nom,
                    "TIPO_SECCION": "SR",
                    "LA_PLATA": "",
                    "Limite_Inferior": tar,
                    "Limite_Superior": tar,
                })

    return pd.DataFrame(filas)


def _generar_formato_historico_161(df_limpia, anio, mes_abrev, reso):
    mapa = {
        r["CONCAT"]: (r["Limite_Inferior"], r["Limite_Superior"])
        for _, r in df_limpia.drop_duplicates("CONCAT").iterrows()
    }
    tramos_9 = ["0-3", "3-6", "6-12", "12-27", "27-45", "45-60", "60-75", "75-90", "90-150"]
    filas = []

    def add_row(concat, ts_desc, ts, sec, km, nom, tipo_sec, lp_flag, li, ls):
        filas.append({
            "CONCAT": concat, "Año": anio, "Mes": mes_abrev, "Reso": reso,
            "TS_Desc": ts_desc, "TS": ts, "Seccion": sec, "KM": km,
            "Nominalizacion": nom, "TIPO SECCION": tipo_sec, "LA PLATA": lp_flag,
            "Limite Inferior": li, "Limite Superior": ls,
        })

    for cod_ts, desc_ts, ts_corto, nom, _ in MULTIPLICADORES:
        for sec in range(1, 10):
            key = f"{sec}S{cod_ts}"
            li, ls = mapa.get(key, (0.0, 0.0))
            add_row(key, desc_ts, ts_corto, sec, tramos_9[sec - 1], nom, "S", "", 0.0, ls)

    for cod_ts, desc_ts, ts_corto, nom, _ in MULTIPLICADORES:
        key = f"1-4KM{cod_ts}"
        li, ls = mapa.get(key, (0.0, 0.0))
        for banda in BANDAS_KM_1_4:
            add_row(key, desc_ts, ts_corto, "1-4", banda, nom, "KM", "", li, ls)

    for cod_ts, desc_ts, ts_corto, nom in [
        ("CN", "COMUN", "C", "N"), ("EN", "EXPRESO", "E", "N"),
        ("CSN", "COMUN", "C", "SN"), ("ESN", "EXPRESO", "E", "SN"),
    ]:
        for sec in range(1, 10):
            key = f"{sec}S{cod_ts}LP"
            li, ls = mapa.get(key, (0.0, 0.0))
            add_row(key, desc_ts, ts_corto, sec, tramos_9[sec - 1], nom, "S", "LP", li, ls)

    for cod_ts, desc_ts, ts_corto, nom, _ in MULTIPLICADORES:
        for sec, rango_km, _, _ in TRAMOS_KP:
            key = f"{sec}KP{cod_ts}"
            li, ls = mapa.get(key, (0.0, 0.0))
            add_row(key, desc_ts, ts_corto, sec, rango_km, nom, "KP", "", li, ls)

    for suf, nom in [("SRSRN", "N"), ("SRSRSN", "SN")]:
        for sec in range(1, 6):
            add_row(f"{sec}{suf}", "SEMI RAPIDO", "SR", sec, tramos_9[sec - 1], nom, "SR", "", 0.0, 0.0)

    for key_base, ts_desc, ts, km_hist, nom, concat_hist in PUENTE_HISTORICO:
        li, ls = mapa.get(f"{key_base}2", (0.0, 0.0))
        add_row(concat_hist, ts_desc, ts, "1-4", km_hist, nom, "KM", "2", li, ls)

    return pd.DataFrame(filas)


def _construir_diccionarios_ttr(grillas):
    return {
        jur: {
            r["CONCAT"]: (r["Limite_Inferior"], r["Limite_Superior"])
            for _, r in grillas[jur].drop_duplicates("CONCAT").iterrows()
        }
        for jur in ["JN", "PBA", "DF"]
    }


def _generar_excels_m1(grillas, ctrl_kp, cfg):
    """Genera ambos formatos de Excel una sola vez y devuelve sus bytes."""
    buf_limpia = io.BytesIO()
    with pd.ExcelWriter(buf_limpia, engine="openpyxl") as writer:
        for jur, df_g in grillas.items():
            df_g.to_excel(writer, sheet_name=jur, index=False)
        ctrl_kp["PBA"].to_excel(writer, sheet_name="Ctrl_KP_PBA", index=False)
        ctrl_kp["JN"].to_excel(writer, sheet_name="Ctrl_KP_JN", index=False)

    buf_161 = io.BytesIO()
    mes_abrev = cfg["MES_NOMBRE"][:3].upper()
    with pd.ExcelWriter(buf_161, engine="openpyxl") as writer:
        for jur, df_g in grillas.items():
            df_h = _generar_formato_historico_161(df_g, cfg["ANIO"], mes_abrev, cfg["RESOLUCION"])
            df_h.to_excel(writer, sheet_name=f"{jur}_161", index=False)

    return buf_limpia.getvalue(), buf_161.getvalue()


def render():
    st.subheader("1. Carga de Tarifas Base NNSS y Cálculo de Bandas")
    st.markdown(
        "Ingresá las **5 secciones base (`1SCN` a `5SCN`)** y los parámetros de las kilométricas "
        "(`Terminal`, `Base Pasajero/km` y `Boleto Min`). El motor calcula todos los multiplicadores, "
        "tramos `KP` (5 a 9), `Zona Puente`, `La Plata` y `Semi Rápido (SR)`."
    )

    col_jn, col_pba, col_df = st.columns([1, 1.3, 1])

    with col_jn:
        st.markdown("#### 🇦🇷 Jurisdicción Nacional (JN)")
        dec_jn = st.number_input("Decimales JN", value=3, min_value=2, max_value=4, key="dec_jn")
        df_jn_in = st.data_editor(
            pd.DataFrame({
                "Sección": ["1SCN", "2SCN", "3SCN", "4SCN", "5SCN"],
                "Tarifa Base ($)": [742.810, 861.660, 1002.800, 1151.360, 1337.060],
            }),
            hide_index=True, width="stretch", key="ed_jn",
        )
        term_jn = st.number_input("Terminal KP JN ($)", value=247.120, format="%.3f", key="term_jn")
        bkm_jn = st.number_input("Base Pasajero / km JN ($)", value=37.740, format="%.3f", key="bkm_jn")
        km_jn = st.number_input("Boleto Min (1-4KMCN) JN ($)", value=977.284, format="%.3f", key="km_jn")

    with col_pba:
        st.markdown("#### 🏛️ Provincia (PBA)")
        dec_pba = st.number_input("Decimales PBA", value=2, min_value=2, max_value=4, key="dec_pba")
        df_pba_in = st.data_editor(
            pd.DataFrame({
                "Sección": ["1SCN", "2SCN", "3SCN", "4SCN", "5SCN"],
                "Base PBA ($)": [1164.47, 1310.02, 1455.58, 1746.70, 2053.54],
                "Base La Plata ($)": [1268.20, 1398.11, 1560.77, 1871.76, 2177.59],
            }),
            hide_index=True, width="stretch", key="ed_pba",
        )
        term_pba = st.number_input("Terminal KP PBA ($)", value=441.67, format="%.2f", key="term_pba")
        bkm_pba = st.number_input("Base Pasajero / km PBA ($)", value=67.47, format="%.2f", key="bkm_pba")
        km_pba = st.number_input("Boleto Min (1-4KMCN) PBA ($)", value=1532.03, format="%.2f", key="km_pba")

    with col_df:
        st.markdown("#### 🏙️ Distrito Federal (DF / CABA)")
        dec_df = st.number_input("Decimales DF", value=2, min_value=2, max_value=4, key="dec_df")
        df_df_in = st.data_editor(
            pd.DataFrame({
                "Sección": ["1SCN", "2SCN", "3SCN", "4SCN", "5SCN"],
                "Base DF ($)": [887.99, 986.70, 1062.70, 1138.77, 1217.48],
            }),
            hide_index=True, width="stretch", key="ed_df",
        )
        with st.expander("Servicio Semi Rápido (SR - JN)", expanded=False):
            df_sr_in = st.data_editor(
                pd.DataFrame({
                    "Sección": ["1SRN", "2SRN", "3SRN", "4SRN", "5SRN"],
                    "Base SR ($)": [595.67, 620.15, 667.94, 715.76, 763.24],
                }),
                hide_index=True, width="stretch", key="ed_sr",
            )

    if st.button("🚀 Calcular Grilla Tarifaria y Activar para Matcheo TTR", type="primary", width="stretch"):
        s_jn = df_jn_in["Tarifa Base ($)"].tolist()
        sr_jn = df_sr_in["Base SR ($)"].tolist()
        s_pba = df_pba_in["Base PBA ($)"].tolist()
        lp_pba = df_pba_in["Base La Plata ($)"].tolist()
        s_df = df_df_in["Base DF ($)"].tolist()

        grillas = {
            "JN": _generar_grilla_limpia(s_jn, None, km_jn, term_jn, bkm_jn, sr_jn, int(dec_jn)),
            "PBA": _generar_grilla_limpia(s_pba, lp_pba, km_pba, term_pba, bkm_pba, None, int(dec_pba)),
            "DF": _generar_grilla_limpia(s_df, None, None, None, None, None, int(dec_df)),
        }
        ctrl_kp = {
            "JN": _generar_planilla_control_kp(term_jn, bkm_jn, int(dec_jn)),
            "PBA": _generar_planilla_control_kp(term_pba, bkm_pba, int(dec_pba)),
        }
        b_limpia, b_161 = _generar_excels_m1(grillas, ctrl_kp, st.session_state["cfg"])

        st.session_state["grillas_tarifas"] = grillas
        st.session_state["ctrl_kp"] = ctrl_kp
        st.session_state["diccionarios_ttr"] = _construir_diccionarios_ttr(grillas)
        st.session_state["m1_excel_limpia"] = b_limpia
        st.session_state["m1_excel_161"] = b_161
        st.session_state["tarifas_calculadas"] = True
        st.success("✅ Tarifas calculadas y guardadas en memoria para el Módulo 3.")
    if st.session_state["tarifas_calculadas"]:
        grillas = st.session_state["grillas_tarifas"]
        ctrl_kp = st.session_state["ctrl_kp"]
        cfg = st.session_state["cfg"]

        # Si venía restaurado de checkpoint sin los bytes de descarga, se generan una sola vez
        if "m1_excel_limpia" not in st.session_state or "m1_excel_161" not in st.session_state:
            b_limpia, b_161 = _generar_excels_m1(grillas, ctrl_kp, cfg)
            st.session_state["m1_excel_limpia"] = b_limpia
            st.session_state["m1_excel_161"] = b_161

        st.divider()
        st.markdown("#### 📋 Planilla Control de Kilométricas (Secciones 5 a 9 — Nominalizada y Sin Nominalizar)")
        jur_ctrl = st.radio("Jurisdicción Control KP:", ["PBA", "JN"], horizontal=True, key="rad_ctrl")

        def _fmt_ar(val, dec=2):
            if pd.isna(val):
                return ""
            if isinstance(val, str):
                v = val.replace("%", "").replace(",", ".").strip()
                try:
                    num = float(v)
                except ValueError:
                    return val
            else:
                num = float(val)
            return f"{num:,.{dec}f}".replace(",", "X").replace(".", ",").replace("X", ".")

        def _fmt_pct_ar(val):
            if pd.isna(val):
                return ""
            if isinstance(val, str):
                v = val.replace("%", "").replace(",", ".").strip()
                try:
                    num = float(v)
                except ValueError:
                    return val
                return f"{_fmt_ar(num, 2)}%"
            num = float(val)
            if abs(num) <= 1:
                num *= 100
            return f"{_fmt_ar(num, 2)}%"

        df_ctrl_show = ctrl_kp[jur_ctrl]
        fmt_ctrl = {}
        for col in df_ctrl_show.columns:
            if col == "SECCION" or col.startswith("KM_"):
                fmt_ctrl[col] = lambda v: _fmt_ar(v, 0)
            elif col.endswith("_VAR"):
                fmt_ctrl[col] = _fmt_pct_ar
            elif col.startswith(("NOM_", "SN_")):
                fmt_ctrl[col] = lambda v: _fmt_ar(v, 2)

        st.dataframe(
            df_ctrl_show.style.format(fmt_ctrl),
            width="stretch",
            hide_index=True,
        )

        st.divider()
        formato_exp = st.radio(
            "Formato de exportación Excel:",
            ["Limpia (Grilla + Control KP)", "Histórico 161"],
            horizontal=True,
            key="rad_fmt_exp_m1",
        )
        data_descarga = (
            st.session_state["m1_excel_limpia"]
            if "Limpia" in formato_exp
            else st.session_state["m1_excel_161"]
        )
        nombre_archivo = (
            f"Grilla_Tarifas_{cfg['MES_NOMBRE']}_{cfg['ANIO']}.xlsx"
            if "Limpia" in formato_exp
            else f"Grilla_161_{cfg['MES_NOMBRE']}_{cfg['ANIO']}.xlsx"
        )
        st.download_button(
            label="📥 Descargar Excel Tarifario",
            data=data_descarga,
            file_name=nombre_archivo,
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            width="stretch",
        )
