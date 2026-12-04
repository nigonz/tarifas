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

# Estructura histórica de la Zona Puente (filas 155-160 del Excel original)
PUENTE_HISTORICO = [
    ("1-4KMCN",   "COMUN",   "C",  "45-60",  "N",  "1-4KMCN2"),
    ("1-4KMEN",   "COMUN",   "C",  "60-75",  "N",  "1-4KMCN2"),
    ("1-4KMEAN",  "COMUN",   "C",  "75-90",  "N",  "1-4KMCN2"),
    ("1-4KMCSN",  "COMUN",   "C",  "90-150", "SN", "1-4KMCSN2"),
    ("1-4KMESN",  "EXPRESO", "E",  "0-3",    "SN", "1-4KMESN2"),
    ("1-4KMEASN", "EXPRESO", "E",  "3-6",    "SN", "1-4KMESN2"),
]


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

    # 6. Servicio Rural (SRN y SRSN)
    if sr_base and any(v > 0 for v in sr_base):
        for cod_sr, nom, mult in [("SRN", "N", 1.0), ("SRSN", "SN", 1.5)]:
            for sec, val in enumerate(sr_base, start=1):
                tar = round(val * mult, dec)
                filas.append({
                    "CONCAT": f"{sec}{cod_sr}",
                    "TS_DESC": "SERVICIO RURAL",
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
    """Reconstruye las 161 filas exactas del Excel histórico (incluyendo secciones 6-9 en 0 y tramos puente)."""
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

    # Bloque S (54 filas: 6 combinaciones x 9 secciones, 6..9 en 0)
    for cod_ts, desc_ts, ts_corto, nom, _ in MULTIPLICADORES:
        for sec in range(1, 10):
            key = f"{sec}S{cod_ts}"
            li, ls = mapa.get(key, (0.0, 0.0))
            add_row(key, desc_ts, ts_corto, sec, tramos_9[sec - 1], nom, "S", "", 0.0 if sec <= 5 else 0.0, ls)

    # Bloque 1-4KM (24 filas)
    for cod_ts, desc_ts, ts_corto, nom, _ in MULTIPLICADORES:
        key = f"1-4KM{cod_ts}"
        li, ls = mapa.get(key, (0.0, 0.0))
        for banda in BANDAS_KM_1_4:
            add_row(key, desc_ts, ts_corto, "1-4", banda, nom, "KM", "", li, ls)

    # Bloque La Plata (36 filas: 4 combinaciones x 9 secciones, 6..9 en 0)
    for cod_ts, desc_ts, ts_corto, nom in [
        ("CN", "COMUN", "C", "N"), ("EN", "EXPRESO", "E", "N"),
        ("CSN", "COMUN", "C", "SN"), ("ESN", "EXPRESO", "E", "SN"),
    ]:
        for sec in range(1, 10):
            key = f"{sec}S{cod_ts}LP"
            li, ls = mapa.get(key, (0.0, 0.0))
            add_row(key, desc_ts, ts_corto, sec, tramos_9[sec - 1], nom, "S", "LP", li, ls)

    # Bloque KP (30 filas)
    for cod_ts, desc_ts, ts_corto, nom, _ in MULTIPLICADORES:
        for sec, rango_km, _, _ in TRAMOS_KP:
            key = f"{sec}KP{cod_ts}"
            li, ls = mapa.get(key, (0.0, 0.0))
            add_row(key, desc_ts, ts_corto, sec, rango_km, nom, "KP", "", li, ls)

    # Bloque SR histórico (10 filas: 1SRSRN..5SRSRN y 1SRSRSN..5SRSRSN en 0)
    for suf, nom in [("SRSRN", "N"), ("SRSRSN", "SN")]:
        for sec in range(1, 6):
            add_row(f"{sec}{suf}", "COMUN", "SR", sec, tramos_9[sec - 1], nom, "SR", "", 0.0, 0.0)

    # Bloque Puente histórico (6 filas con etiquetas y tramos originales)
    for key_base, ts_desc, ts, km_hist, nom, concat_hist in PUENTE_HISTORICO:
        li, ls = mapa.get(f"{key_base}2", (0.0, 0.0))
        add_row(concat_hist, ts_desc, ts, "1-4", km_hist, nom, "KM", "2", li, ls)

    return pd.DataFrame(filas)


def _construir_diccionarios_ttr(grillas):
    """Arma en memoria las bandas tarifarias exactas para el Módulo 3 (Rama A)."""
    # JN manda sobre SGI/SGIKM nacionales; PBA aporta La Plata y su propia grilla
    d_jn = {
        r["CONCAT"]: (r["Limite_Inferior"], r["Limite_Superior"])
        for _, r in grillas["JN"].drop_duplicates("CONCAT").iterrows()
    }
    d_pba = {
        r["CONCAT"]: (r["Limite_Inferior"], r["Limite_Superior"])
        for _, r in grillas["PBA"].drop_duplicates("CONCAT").iterrows()
    }
    d_df = {
        r["CONCAT"]: (r["Limite_Inferior"], r["Limite_Superior"])
        for _, r in grillas["DF"].drop_duplicates("CONCAT").iterrows()
    }
    return {"JN": d_jn, "PBA": d_pba, "DF": d_df}


def render():
    st.subheader("1. Carga de Tarifas Base NNSS y Cálculo de Bandas")
    st.markdown(
        "Ingresá las **5 secciones base (`1SCN` a `5SCN`)** y parámetros de cada jurisdicción. "
        "El motor calcula automáticamente los multiplicadores (`CN`, `EN`, `EAN`, `CSN`, `ESN`, `EASN`), "
        "los rangos `KP`, la `Zona Puente` y `La Plata`, alimentando directo al **Módulo 3 (Matcheo TTR)**."
    )

    col_jn, col_pba, col_df = st.columns(3)

    with col_jn:
        st.markdown("#### 🇦🇷 Jurisdicción Nacional (JN)")
        dec_jn = st.number_input("Decimales JN", value=3, min_value=2, max_value=4, key="dec_jn")
        df_jn_in = st.data_editor(
            pd.DataFrame({
                "Sección": ["1SCN", "2SCN", "3SCN", "4SCN", "5SCN"],
                "Tarifa Base ($)": [742.810, 861.660, 1002.800, 1151.360, 1337.060],
            }),
            hide_index=True, use_container_width=True, key="ed_jn",
        )
        term_pba = st.number_input("Terminal KP PBA ($)", value=441.67, format="%.2f", key="term_pba")
        bkm_pba = st.number_input("Base Pasajero / km PBA ($)", value=67.47, format="%.2f", key="bkm_pba")
        km_pba = st.number_input("Boleto Min (1-4KMCN) PBA ($)", value=1532.03, format="%.2f", key="km_pba")

    with col_pba:
        st.markdown("#### 🏛️ Provincia de Buenos Aires (PBA)")
        dec_pba = st.number_input("Decimales PBA", value=2, min_value=2, max_value=4, key="dec_pba")
        df_pba_in = st.data_editor(
            pd.DataFrame({
                "Sección": ["1SCN", "2SCN", "3SCN", "4SCN", "5SCN"],
                "Base PBA ($)": [1164.47, 1310.02, 1455.58, 1746.70, 2053.54],
                "Base La Plata ($)": [1268.20, 1398.11, 1560.77, 1871.76, 2177.59],
            }),
            hide_index=True, use_container_width=True, key="ed_pba",
        )
        km_pba = st.number_input("1-4KMCN (Mínimo KM) PBA", value=1532.03, format="%.2f", key="km_pba")
        term_pba = st.number_input("Terminal KP PBA", value=441.67, format="%.2f", key="term_pba")
        bkm_pba = st.number_input("Valor por KM KP PBA", value=67.47, format="%.2f", key="bkm_pba")

    with col_df:
        st.markdown("#### 🏙️ Distrito Federal (DF / CABA)")
        dec_df = st.number_input("Decimales DF", value=2, min_value=2, max_value=4, key="dec_df")
        df_df_in = st.data_editor(
            pd.DataFrame({
                "Sección": ["1SCN", "2SCN", "3SCN", "4SCN", "5SCN"],
                "Base DF ($)": [887.99, 986.70, 1062.70, 1138.77, 1217.48],
            }),
            hide_index=True, use_container_width=True, key="ed_df",
        )
        with st.expander("Servicio Rural (Opcional - JN)", expanded=False):
            df_sr_in = st.data_editor(
                pd.DataFrame({
                    "Sección": ["1SRN", "2SRN", "3SRN", "4SRN", "5SRN"],
                    "Base SR ($)": [595.67, 620.15, 667.94, 715.76, 763.24],
                }),
                hide_index=True, use_container_width=True, key="ed_sr",
            )

    if st.button("🚀 Calcular Grilla Tarifaria y Activar para Matcheo TTR", type="primary", use_container_width=True):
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
        st.session_state["grillas_tarifas"] = grillas
        st.session_state["diccionarios_ttr"] = _construir_diccionarios_ttr(grillas)
        st.session_state["tarifas_calculadas"] = True
        st.success("✅ Tarifas calculadas y guardadas en memoria para el Módulo 3.")

    if st.session_state["tarifas_calculadas"]:
        grillas = st.session_state["grillas_tarifas"]
        cfg = st.session_state["cfg"]

        st.divider()
        c_prev, c_desc = st.columns([2, 1])
        with c_prev:
            jur_ver = st.radio("Vista previa de grilla limpia:", ["JN", "PBA", "DF"], horizontal=True)
            st.dataframe(grillas[jur_ver], use_container_width=True, height=320)

        with c_desc:
            st.markdown("#### 📥 Descarga de Excel")
            formato_exp = st.radio(
                "Formato de exportación:",
                [
                    "Grilla Limpia (Sin filas en 0 ni duplicados)",
                    "Formato Histórico (161 filas compatible Excel)",
                ],
            )

            buffer = io.BytesIO()
            with pd.ExcelWriter(buffer, engine="openpyxl") as writer:
                if "Limpia" in formato_exp:
                    for jur, df_g in grillas.items():
                        df_g.to_excel(writer, sheet_name=jur, index=False)
                else:
                    mes_abrev = cfg["MES_NOMBRE"][:3].upper()
                    for jur, df_g in grillas.items():
                        df_h = _generar_formato_historico_161(df_g, cfg["ANIO"], mes_abrev, cfg["RESOLUCION"])
                        df_h.to_excel(writer, sheet_name=f"{jur}_161", index=False)

            nombre_archivo = f"Tarifas_Comerciales_{cfg['MES_ETIQUETA']}.xlsx"
            st.download_button(
                label=f"⬇️ Descargar {nombre_archivo}",
                data=buffer.getvalue(),
                file_name=nombre_archivo,
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
            )
