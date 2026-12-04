import streamlit as st
from modules import m1_tarifario, m2_ingesta_ats, m3_matcheo_ttr, m4_be_tmp

st.set_page_config(
    page_title="Sistema TTR & Compensaciones",
    page_icon="🚌",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Estilos sobrios para lectura analítica
st.markdown(
    """
    <style>
        .block-container { padding-top: 1.5rem; padding-bottom: 2rem; }
        h1, h2, h3 { color: #0F4C5C; }
        div[data-testid="stMetricValue"] { color: #0F4C5C; font-weight: 700; }
        .stButton>button[kind="primary"] {
            background-color: #0F4C5C;
            border-color: #0F4C5C;
        }
        .stButton>button[kind="primary"]:hover {
            background-color: #E36414;
            border-color: #E36414;
        }
    </style>
    """,
    unsafe_allow_html=True,
)

# Inicialización de estado global
DEFAULT_STATE = {
    "tarifas_calculadas": False,
    "grillas_tarifas": None,
    "diccionarios_ttr": None,
    "bases_cargadas": False,
    "df_dggi_dom": None,
    "df_dggi_tar": None,
    "nom_gt": None,
    "nom_ts": None,
    "ttr_reso": None,
    "ttr_sgii": None,
    "tarifas_ns": None,
    "df_ttr_procesado": None,
    "df_be_procesado": None,
}
for k, v in DEFAULT_STATE.items():
    if k not in st.session_state:
        st.session_state[k] = v

# --- BARRA LATERAL: PANEL DE CONFIGURACIÓN ÚNICA ---
with st.sidebar:
    st.title("⚙️ Configuración Mensual")
    st.caption("Parámetros globales del período de liquidación")

    anio = st.number_input("Año", min_value=2024, max_value=2030, value=2026, step=1)
    mes_nombre = st.selectbox(
        "Mes de Liquidación",
        ["Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio",
         "Julio", "Agosto", "Septiembre", "Octubre", "Noviembre", "Diciembre"],
        index=9,  # Octubre por defecto
    )
    mes_num = [
        "Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio",
        "Julio", "Agosto", "Septiembre", "Octubre", "Noviembre", "Diciembre"
    ].index(mes_nombre) + 1

    mes_etiqueta = f"{mes_nombre}-{str(anio)[-2:]}"
    mes_archivo = f"{mes_num:02d}{anio}"
    resolucion = st.text_input("Resolución Vigente", value="80")
    mes_nomenclador = st.text_input("Período en Nomenclador 04 (col. MES)", value="OCT-ENE")
    iva = st.number_input("Alícuota IVA (Factor)", value=1.105, format="%.3f")

    st.session_state["cfg"] = {
        "ANIO": int(anio),
        "MES_NOMBRE": mes_nombre,
        "MES_ETIQUETA": mes_etiqueta,
        "MES_ARCHIVO": mes_archivo,
        "RESOLUCION": str(resolucion).strip(),
        "MES_NOMENCLADOR": str(mes_nomenclador).strip(),
        "IVA": float(iva),
    }

    st.divider()
    st.subheader("Estado del Flujo")
    st.write(f"{'✅' if st.session_state['tarifas_calculadas'] else '⬜'} **M1:** Grilla Tarifaria")
    st.write(f"{'✅' if st.session_state['bases_cargadas'] else '⬜'} **M2:** Bases & Nomencladores")
    st.write(f"{'✅' if st.session_state['df_ttr_procesado'] is not None else '⬜'} **M3:** Matcheo TTR & Web")
    st.write(f"{'✅' if st.session_state['df_be_procesado'] is not None else '⬜'} **M4:** BE, TMP & Health Check")

st.title("🚌 Consola de Liquidación TTR, ATS y Boleto Estudiantil")
st.caption(f"Período activo: **{mes_etiqueta}** | Resolución **{resolucion}** | Archivo salida: **{mes_archivo}**")

tab1, tab2, tab3, tab4 = st.tabs([
    "1️⃣ Motor de Tarifas",
    "2️⃣ Ingesta & Auditoría ATS",
    "3️⃣ Rama A: Matcheo TTR & Web",
    "4️⃣ Rama B: BE, TMP & Health Check",
])

with tab1:
    m1_tarifario.render()
with tab2:
    m2_ingesta_ats.render()
with tab3:
    m3_matcheo_ttr.render()
with tab4:
    m4_be_tmp.render()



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
        km_jn = st.number_input("1-4KMCN (Mínimo KM) JN", value=977.284, format="%.3f", key="km_jn")
        term_jn = st.number_input("Terminal KP JN", value=247.120, format="%.3f", key="term_jn")
        bkm_jn = st.number_input("Valor por KM KP JN", value=37.740, format="%.3f", key="bkm_jn")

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




import pandas as pd
import streamlit as st

fmt_int = lambda x: f"{x:,.0f}".replace(",", ".")
fmt_ars = lambda x: f"$ {x:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def render():
    st.subheader("2. Carga de Bases del Mes y Auditoría ATS (Contrato 621)")
    st.markdown(
        "Subí el **Proceso Madre (`DGGI_ITG_New_ATS`)** y los nomencladores/tarifas de referencia. "
        "Al procesarlos se valida la conservación de usos entre ramas y el **Ratio Efectivo ATS** en JN AMBA."
    )

    c1, c2 = st.columns(2)
    with c1:
        f_dggi = st.file_uploader("1. Proceso Madre (DGGI_ITG_New_ATS_*.xlsx)", type=["xlsx"], key="up_dggi")
        f_tarifas = st.file_uploader("2. Tarifas Informadas NNSS (Base01)", type=["xlsx"], key="up_tar")
        f_ttr_reso = st.file_uploader("3. TTR Teórica Resoluciones (Hojas TTR y SGII)", type=["xlsx"], key="up_reso")
    with c2:
        f_nom_gt = st.file_uploader("4. Nomenclador v2 (ID_LINEA, CUIT, Razón Social)", type=["xlsx"], key="up_nom_gt")
        f_nom_ts = st.file_uploader("5. Nomenclador Ramal - TS (IdRamalNS)", type=["xlsx"], key="up_nom_ts")

    archivos_ok = all([f_dggi, f_tarifas, f_ttr_reso, f_nom_gt, f_nom_ts])

    if st.button("📥 Cargar Bases y Ejecutar Auditoría ATS", type="primary", disabled=not archivos_ok, use_container_width=True):
        with st.spinner("Leyendo hojas de Excel en memoria..."):
            st.session_state["df_dggi_dom"] = pd.read_excel(f_dggi, sheet_name="Resumen_Tarifario_Dominio", engine="openpyxl")
            st.session_state["df_dggi_tar"] = pd.read_excel(f_dggi, sheet_name="Resumen_Tarifario", engine="openpyxl")
            st.session_state["tarifas_ns"] = pd.read_excel(f_tarifas, sheet_name="Base01", engine="openpyxl")
            st.session_state["ttr_reso"] = pd.read_excel(f_ttr_reso, sheet_name="TTR", engine="openpyxl")
            st.session_state["ttr_sgii"] = pd.read_excel(f_ttr_reso, sheet_name="SGII", engine="openpyxl")
            st.session_state["nom_gt"] = pd.read_excel(f_nom_gt, engine="openpyxl")
            st.session_state["nom_ts"] = pd.read_excel(f_nom_ts, engine="openpyxl")
            st.session_state["bases_cargadas"] = True

    if st.session_state["bases_cargadas"]:
        df_dom = st.session_state["df_dggi_dom"]
        df_tar = st.session_state["df_dggi_tar"]

        usos_dom = pd.to_numeric(df_dom["USOS"], errors="coerce").fillna(0).sum()
        usos_tar = pd.to_numeric(df_tar["USOS"], errors="coerce").fillna(0).sum()
        diff_usos = usos_dom - usos_tar

        # Cálculo Ratio Efectivo ATS JN AMBA (Contrato 621)
        mask_jn_621 = (
            df_tar["GRUPO_TARIFARIO"].isin(["SGI", "SGII", "SGIKM"])
            & (pd.to_numeric(df_tar["CONTRATO"], errors="coerce") == 621)
        )
        monto_621 = pd.to_numeric(df_tar.loc[mask_jn_621, "RECAUDACION"], errors="coerce").fillna(0).sum()
        ats_621 = pd.to_numeric(df_tar.loc[mask_jn_621, "DESCUENTO_ATRIBUTOS"], errors="coerce").fillna(0).sum()
        ratio_ats = (ats_621 / (monto_621 + ats_621) * 100) if (monto_621 + ats_621) > 0 else 0.0
        en_rango = 52.0 <= ratio_ats <= 55.5

        st.divider()
        st.markdown("#### 📊 Control de Integridad & Auditoría ATS (Contrato 621)")
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Usos Rama A (Dominio)", fmt_int(usos_dom))
        m2.metric("Usos Rama B (Tarifario)", fmt_int(usos_tar), delta=f"{fmt_int(diff_usos)} dif.")
        m3.metric("ATS Bruto 621 (JN AMBA)", fmt_ars(ats_621))
        m4.metric(
            "Ratio Efectivo ATS [52% - 55,5%]",
            f"{ratio_ats:.2f}%",
            delta="OK en banda" if en_rango else "REVISAR DESVÍO",
            delta_color="normal" if en_rango else "inverse",
        )

        if not en_rango:
            st.warning(
                f"El Ratio Efectivo ATS ({ratio_ats:.2f}%) está fuera de la banda esperada [52,0% - 55,5%]. "
                "Verificá si corresponde usar la versión ajustada `DGGI_ITG_New_ATS_..._ATS_621.xlsx`."
            )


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


import io
import numpy as np
import pandas as pd
import streamlit as st

fmt_int = lambda x: f"{x:,.0f}".replace(",", ".")
fmt_ars = lambda x: f"$ {x:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _calcular_tarifa_ponderada(df_base, col_grupo):
    df_f = df_base[df_base["TARIFA BASE ITG"] > 0.6].copy()
    totales = df_f.groupby(col_grupo)["CANTIDAD_USOS"].sum().rename("TotalBoletos")
    df_f = df_f.merge(totales, on=col_grupo, how="left")
    df_f["TarifaPonderada"] = df_f["TARIFA BASE ITG"] * (df_f["CANTIDAD_USOS"] / df_f["TotalBoletos"])
    return df_f.groupby(col_grupo)["TarifaPonderada"].sum().reset_index(name="TarifaMediaPonderada")


def _ejecutar_rama_b(df_dggi_tar, nom_ts, tarifas_ns, cfg):
    iva = cfg["IVA"]
    be_ = df_dggi_tar.copy()
    be_.rename(columns={
        "LINEA_SILAS_DNGFF": "Linea SILAS DNGFF",
        "TARIFA": "TARIFA BASE ITG",
        "USOS": "CANTIDAD_USOS",
        "RECAUDACION": "MONTO",
    }, inplace=True)

    be_["COMP. ITG s/IVA"] = (be_["TOTAL DESC POR INTEGRACION"] / iva).round(2)
    be_["COMP. ATS s/IVA"] = np.where(be_["CONTRATO"] == 621, (be_["DESCUENTO_ATRIBUTOS"] / iva), 0.0).round(2)

    minimas_por_ramal = tarifas_ns.groupby("ID_RAMAL")[["PLENA"]].min().reset_index().rename(columns={"PLENA": "MIN_PLENA"})

    be_ = be_.merge(
        nom_ts[["IdRamalNS", "TIPO DE SERVICIO FINAL"]].drop_duplicates("IdRamalNS"),
        left_on="RAMAL", right_on="IdRamalNS", how="left",
    )
    be_ = be_.merge(minimas_por_ramal, left_on="RAMAL", right_on="ID_RAMAL", how="left")
    be_.drop(columns=["IdRamalNS", "ID_RAMAL"], inplace=True, errors="ignore")
    be_.rename(columns={"TIPO DE SERVICIO FINAL": "Tipo_Servicio"}, inplace=True)

    tarifa_baja = be_["TARIFA BASE ITG"] <= 0.5
    conds_be = [
        be_["CONTRATO"].isin([830, 833]),
        be_["CONTRATO"].isin([831, 832]),
        be_["CONTRATO"].isin([621, 0]),
    ]
    res_be = [
        be_["MIN_PLENA"] - 0.1,
        be_["MIN_PLENA"] - 0.5,
        0.0,
    ]
    be_["Tarifa_BE"] = np.where(~tarifa_baja, 0.0, np.select(conds_be, res_be, default=(be_["MIN_PLENA"] - be_["TARIFA BASE ITG"])))
    be_["COMP. BE s/IVA"] = np.where(tarifa_baja, (be_["Tarifa_BE"] * be_["CANTIDAD_USOS"]) / iva, 0.0).round(2)

    agrupado_be = be_.groupby(["PROVINCIA", "MUNICIPIO", "ID_LINEA", "Linea SILAS DNGFF"], dropna=False).agg({
        "CANTIDAD_USOS": "sum",
        "COMP. ATS s/IVA": "sum",
        "COMP. ITG s/IVA": "sum",
        "COMP. BE s/IVA": "sum",
        "MONTO": "sum",
    }).reset_index()

    tmp_gt = _calcular_tarifa_ponderada(be_, "GRUPO_TARIFARIO")
    tmp_linea = _calcular_tarifa_ponderada(be_, "ID_LINEA")
    tmp_inp = _calcular_tarifa_ponderada(be_[be_["GRUPO_TARIFARIO"] == "INP"], "ID_LINEA")

    return be_, agrupado_be, tmp_gt, tmp_linea, tmp_inp


def render():
    st.subheader("4. Rama B: Boleto Estudiantil (BE), Tarifa Media Ponderada y Health Check")

    if not st.session_state["bases_cargadas"]:
        st.info("⚠️ Cargá primero las bases del mes en el **Módulo 2 (Ingesta & Auditoría ATS)**.")
        return

    if st.button("🧮 Calcular Boleto Estudiantil, TMP y Health Check", type="primary", use_container_width=True):
        with st.spinner("Calculando compensaciones s/IVA y Tarifa Media Ponderada..."):
            be_, agrupado_be, tmp_gt, tmp_linea, tmp_inp = _ejecutar_rama_b(
                st.session_state["df_dggi_tar"],
                st.session_state["nom_ts"],
                st.session_state["tarifas_ns"],
                st.session_state["cfg"],
            )
            st.session_state["df_be_procesado"] = be_
            st.session_state["agrupado_be"] = agrupado_be
            st.session_state["tmp_resultados"] = (tmp_gt, tmp_linea, tmp_inp)

    if st.session_state["df_be_procesado"] is not None:
        be_ = st.session_state["df_be_procesado"]
        agrupado_be = st.session_state["agrupado_be"]
        tmp_gt, tmp_linea, tmp_inp = st.session_state["tmp_resultados"]
        cfg = st.session_state["cfg"]

        # --- HEALTH CHECK VISUAL ---
        st.divider()
        st.markdown("#### 🩺 Health Check Consolidado (Ramas B1 / B2)")
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("COMP. ITG s/IVA", fmt_ars(be_["COMP. ITG s/IVA"].sum()))
        m2.metric("COMP. ATS s/IVA", fmt_ars(be_["COMP. ATS s/IVA"].sum()))
        m3.metric("COMP. BE s/IVA", fmt_ars(be_["COMP. BE s/IVA"].sum()))

        mask_be_nulo = (be_["TARIFA BASE ITG"] <= 0.5) & (be_["MIN_PLENA"].isna())
        df_nulos_impacto = be_[mask_be_nulo & (~be_["CONTRATO"].isin([621, 0]))]
        m4.metric(
            "Nulos MIN_PLENA (con impacto BE)",
            f"{len(df_nulos_impacto)} filas",
            delta=f"{fmt_int(df_nulos_impacto['CANTIDAD_USOS'].sum())} usos",
            delta_color="off" if len(df_nulos_impacto) == 0 else "inverse",
        )

        # Control de BE negativo y Contrato 830
        mask_be_neg = be_["COMP. BE s/IVA"] < 0
        mask_830 = pd.to_numeric(be_["CONTRATO"], errors="coerce") == 830
        st.caption(
            f"Registros con `COMP. BE s/IVA < 0`: **{mask_be_neg.sum()}** | "
            f"Contrato 830 detectado: **{fmt_int(mask_830.sum())}** filas ({fmt_ars(be_.loc[mask_830, 'COMP. BE s/IVA'].sum())})"
        )

        if len(df_nulos_impacto) > 0:
            with st.expander("⚠️ Detalle de ramales con MIN_PLENA nulo que liquidan BE"):
                st.dataframe(
                    df_nulos_impacto.groupby(["PROVINCIA", "GRUPO_TARIFARIO", "Linea SILAS DNGFF", "RAMAL", "CONTRATO"], dropna=False)["CANTIDAD_USOS"]
                    .sum().reset_index().sort_values("CANTIDAD_USOS", ascending=False),
                    use_container_width=True,
                )

        c_tmp, c_desc = st.columns([2, 1])
        with c_tmp:
            st.markdown("#### 📈 Tarifa Media Ponderada por Grupo Tarifario")
            st.dataframe(tmp_gt, use_container_width=True, hide_index=True)

        with c_desc:
            st.markdown("#### 📥 Descargas Rama B")
            buf_be = io.BytesIO()
            with pd.ExcelWriter(buf_be, engine="openpyxl") as writer:
                be_.to_excel(writer, sheet_name="LiquidacionNL_DGGI", index=False)
                agrupado_be.to_excel(writer, sheet_name="Resumen_x_Linea", index=False)

            st.download_button(
                label=f"⬇️ LiquidacionNL_DGGI_{cfg['MES_ARCHIVO']}.xlsx",
                data=buf_be.getvalue(),
                file_name=f"LiquidacionNL_DGGI_{cfg['MES_ARCHIVO']}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
            )

            buf_tmp = io.BytesIO()
            with pd.ExcelWriter(buf_tmp, engine="openpyxl") as writer:
                tmp_gt.to_excel(writer, sheet_name="Por_Grupo_Tarifario", index=False)
                tmp_linea.to_excel(writer, sheet_name="Por_ID_Linea", index=False)
                tmp_inp.to_excel(writer, sheet_name="Solo_INP", index=False)

            st.download_button(
                label=f"⬇️ tarifa_media_ponderada_{cfg['MES_ARCHIVO']}.xlsx",
                data=buf_tmp.getvalue(),
                file_name=f"tarifa_media_ponderada_{cfg['MES_ARCHIVO']}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
            )
