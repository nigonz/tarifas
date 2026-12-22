import os
import pickle
import pandas as pd
import streamlit as st
import m1_tarifario, m2_ingesta_ats, m3_matcheo_ttr, m4_be_tmp
import m5_historico_ingesta, m6_tableros_ttr
import m7_historico_liquidacion

st.set_page_config(
    page_title="Sistema TTR & Compensaciones",
    page_icon="🚌",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Estilos globales de la consola.
st.markdown(
    """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Bodoni+Moda:wght@400;500;600;700&family=Cormorant+Garamond:wght@400;500;600;700&family=Marcellus&family=Playfair+Display:wght@400;500;600;700&family=Spectral:wght@400;500;600;700&display=swap');

    :root {
        --bg-canvas: #1A2223;
        --bg-sidebar: #141A1B;
        --bg-surface: #232E30;
        --bg-surface-elevated: #283538;
        --bg-header-table: #141B1C;
        --border-subtle: #364648;
        --border-bevel: rgba(247, 244, 234, 0.08);
        --accent-primary: #0E7C6B;
        --accent-primary-hover: #11917D;
        --accent-warm: #E36414;
        --text-main: #F7F4EA;
        --text-muted: #C8B9A0;
        --shadow-sm: 0 4px 10px rgba(0, 0, 0, 0.32), inset 0 1px 0 var(--border-bevel);
        --shadow-md: 0 10px 24px rgba(0, 0, 0, 0.42), 0 2px 6px rgba(0, 0, 0, 0.28), inset 0 1px 0 var(--border-bevel);
        --shadow-lg: 0 16px 36px rgba(0, 0, 0, 0.52), 0 4px 12px rgba(0, 0, 0, 0.32), inset 0 1px 0 rgba(247, 244, 234, 0.12);
        --shadow-inset: inset 0 3px 8px rgba(0, 0, 0, 0.45);
    }

    html,
    body,
    [class*="css"],
    .stApp {
        font-family: "Spectral", Georgia, serif !important;
        background-color: var(--bg-canvas) !important;
        color: var(--text-main) !important;
    }

    p,
    [data-testid="stMarkdownContainer"] {
        font-family: "Spectral", Georgia, serif !important;
    }

    .stApp > header {
        background-color: transparent !important;
    }

    .block-container {
        padding-top: 2rem !important;
        padding-bottom: 3rem !important;
        max-width: 1320px !important;
    }

    [data-testid="stSidebar"] {
        background-color: var(--bg-sidebar) !important;
        border-right: 1px solid rgba(54, 70, 72, 0.65) !important;
        box-shadow: 6px 0 24px rgba(0, 0, 0, 0.45) !important;
    }

    [data-testid="stSidebar"] h1,
    [data-testid="stSidebar"] h2,
    [data-testid="stSidebar"] h3,
    [data-testid="stSidebar"] [data-testid="stHeadingWithActionElements"] * {
        font-family: "Playfair Display", Georgia, serif !important;
        color: var(--text-main) !important;
        text-align: center !important;
        letter-spacing: 0.01em !important;
    }

    [data-testid="stSidebar"] p,
    [data-testid="stSidebar"] [data-testid="stCaptionContainer"] {
        color: var(--text-muted) !important;
        text-align: center !important;
    }

    [data-testid="stSidebar"] label,
    [data-testid="stSidebar"] [data-testid="stWidgetLabel"] p {
        font-family: "Marcellus", serif !important;
        color: var(--text-muted) !important;
        font-size: 0.85rem !important;
        font-weight: 500 !important;
        text-align: left !important;
    }

    div[data-testid="stWidgetLabel"],
    div[data-testid="stWidgetLabel"] p {
        font-family: "Marcellus", serif !important;
        letter-spacing: 0.04em !important;
    }

    [data-testid="stNumberInput"] > div,
    [data-testid="stTextInput"] > div > div,
    [data-baseweb="select"] > div {
        background-color: var(--bg-surface) !important;
        border: 1px solid var(--border-subtle) !important;
        border-radius: 10px !important;
        box-shadow: var(--shadow-sm) !important;
        color: var(--text-main) !important;
        transition: border-color 0.2s ease, box-shadow 0.2s ease !important;
    }

    [data-testid="stNumberInput"] > div:hover,
    [data-testid="stTextInput"] > div > div:hover,
    [data-baseweb="select"] > div:hover {
        border-color: var(--accent-primary) !important;
    }

    [data-testid="stNumberInput"] input,
    [data-testid="stTextInput"] input {
        font-family: "Marcellus", serif !important;
        color: var(--text-main) !important;
        font-variant-numeric: tabular-nums !important;
    }

    [data-testid="stHeadingWithActionElements"] h1,
    .stApp h1 {
        font-family: "Bodoni Moda", Georgia, serif !important;
        font-weight: 700 !important;
        font-size: clamp(2rem, 3.2vw, 2.75rem) !important;
        color: var(--text-main) !important;
        text-align: center !important;
        letter-spacing: -0.01em !important;
        line-height: 1.15 !important;
        margin-bottom: 0.35rem !important;
        text-shadow: 0 3px 14px rgba(0, 0, 0, 0.45) !important;
    }

    [data-testid="stHeadingWithActionElements"] h2,
    [data-testid="stHeadingWithActionElements"] h3,
    [data-testid="stHeadingWithActionElements"] h4,
    .stApp h2,
    .stApp h3,
    .stApp h4 {
        font-family: "Playfair Display", Georgia, serif !important;
        font-weight: 600 !important;
        color: var(--text-main) !important;
        letter-spacing: 0.01em !important;
    }

    [data-testid="stSidebar"] h1,
    [data-testid="stSidebar"] h2,
    [data-testid="stSidebar"] h3 {
        font-family: "Playfair Display", Georgia, serif !important;
    }

    [data-testid="stCaptionContainer"],
    [data-testid="stCaptionContainer"] p {
        font-family: "Spectral", Georgia, serif !important;
        color: var(--text-muted) !important;
        font-size: 0.92rem !important;
    }

    div[data-testid="stTabs"] [data-baseweb="tab-list"],
    div[data-testid="stTabs"] [role="tablist"] {
        gap: 10px !important;
        justify-content: center !important;
        flex-wrap: wrap !important;
        background-color: transparent !important;
        border-bottom: none !important;
        padding: 8px 4px 14px !important;
    }

    div[data-testid="stTabs"] [data-baseweb="tab-highlight"],
    div[data-testid="stTabs"] [data-baseweb="tab-border"] {
        display: none !important;
    }

    div[data-testid="stTabs"] button[aria-label^="Scroll tabs"],
    div[data-testid="stTabs"] [data-testid="stTabScrollButton"] {
        display: none !important;
    }

    div[data-testid="stTabs"] [role="tablist"] :is([role="tab"], button[data-baseweb="tab"]),
    div[data-testid="stTabs"] [data-baseweb="tab-list"] :is(button[role="tab"], button[data-baseweb="tab"]) {
        background-color: var(--bg-surface) !important;
        border: 1px solid var(--border-subtle) !important;
        border-bottom: 2px solid var(--border-subtle) !important;
        border-radius: 12px !important;
        padding: 10px 18px !important;
        height: auto !important;
        box-shadow: var(--shadow-sm) !important;
        transition: all 0.22s ease !important;
    }

    div[data-testid="stTabs"] [role="tablist"] :is([role="tab"], button[data-baseweb="tab"]) :is(p, div, span),
    div[data-testid="stTabs"] [data-baseweb="tab-list"] :is(button[role="tab"], button[data-baseweb="tab"]) :is(p, div, span) {
        font-family: "Marcellus", serif !important;
        font-size: 0.88rem !important;
        font-weight: 600 !important;
        color: var(--text-muted) !important;
        margin: 0 !important;
    }

    div[data-testid="stTabs"] [role="tablist"] :is([role="tab"], button[data-baseweb="tab"]):hover,
    div[data-testid="stTabs"] [data-baseweb="tab-list"] :is(button[role="tab"], button[data-baseweb="tab"]):hover {
        background-color: var(--bg-surface-elevated) !important;
        border-color: var(--accent-primary) !important;
        transform: translateY(-2px) !important;
        box-shadow: var(--shadow-md) !important;
    }

    div[data-testid="stTabs"] [role="tablist"] :is([role="tab"], button[data-baseweb="tab"]):hover :is(p, div, span),
    div[data-testid="stTabs"] [data-baseweb="tab-list"] :is(button[role="tab"], button[data-baseweb="tab"]):hover :is(p, div, span) {
        color: var(--text-main) !important;
    }

    div[data-testid="stTabs"] [role="tablist"] :is([role="tab"], button[data-baseweb="tab"])[aria-selected="true"],
    div[data-testid="stTabs"] [data-baseweb="tab-list"] :is(button[role="tab"], button[data-baseweb="tab"])[aria-selected="true"] {
        background-color: var(--accent-primary) !important;
        border: 1px solid rgba(247, 244, 234, 0.22) !important;
        border-bottom: 3px solid var(--accent-warm) !important;
        transform: translateY(-2px) !important;
        box-shadow: 0 10px 22px rgba(14, 124, 107, 0.35), 0 4px 10px rgba(0, 0, 0, 0.45), inset 0 1px 0 rgba(255, 255, 255, 0.22) !important;
    }

    div[data-testid="stTabs"] [role="tablist"] :is([role="tab"], button[data-baseweb="tab"])[aria-selected="true"] :is(p, div, span),
    div[data-testid="stTabs"] [data-baseweb="tab-list"] :is(button[role="tab"], button[data-baseweb="tab"])[aria-selected="true"] :is(p, div, span) {
        color: var(--text-main) !important;
        font-weight: 700 !important;
    }

    [data-testid="stFileUploader"] section {
        background-color: #161D1E !important;
        border: 1.5px dashed var(--border-subtle) !important;
        border-radius: 14px !important;
        padding: 1rem 1.2rem !important;
        box-shadow: var(--shadow-inset) !important;
        transition: all 0.25s ease !important;
    }

    [data-testid="stFileUploader"] section:hover {
        background-color: var(--bg-surface) !important;
        border-color: var(--accent-primary) !important;
        border-style: solid !important;
        transform: translateY(-2px) !important;
        box-shadow: var(--shadow-md) !important;
    }

    [data-testid="stFileUploaderFile"] {
        background-color: var(--bg-surface-elevated) !important;
        border: 1px solid var(--accent-primary) !important;
        border-radius: 10px !important;
        padding: 6px 10px !important;
        box-shadow: var(--shadow-sm) !important;
    }

    .stButton > button,
    [data-testid="stDownloadButton"] button,
    [data-testid="stFileUploader"] button {
        font-family: "Marcellus", serif !important;
        background-color: var(--bg-surface-elevated) !important;
        color: var(--text-main) !important;
        border: 1px solid var(--border-subtle) !important;
        border-radius: 10px !important;
        font-weight: 600 !important;
        box-shadow: var(--shadow-sm) !important;
        transition: all 0.2s ease !important;
    }

    .stButton > button :is(p, div, span):not([data-testid="stIconMaterial"]):not(.material-symbols-rounded),
    [data-testid="stDownloadButton"] button :is(p, div, span):not([data-testid="stIconMaterial"]):not(.material-symbols-rounded),
    [data-testid="stFileUploader"] button :is(p, div, span):not([data-testid="stIconMaterial"]):not(.material-symbols-rounded) {
        font-family: "Marcellus", serif !important;
    }

    [data-testid="stIconMaterial"],
    .material-symbols-rounded {
        font-family: "Material Symbols Rounded" !important;
    }

    .stButton > button:hover,
    [data-testid="stFileUploader"] button:hover {
        background-color: var(--accent-primary) !important;
        border-color: var(--accent-warm) !important;
        color: var(--text-main) !important;
        transform: translateY(-1px) !important;
        box-shadow: var(--shadow-md) !important;
    }

    .stButton > button[kind="primary"] {
        background-color: var(--accent-warm) !important;
        border: 1px solid rgba(255, 255, 255, 0.2) !important;
        color: var(--text-main) !important;
        padding: 0.6rem 1.4rem !important;
        box-shadow: 0 8px 20px rgba(227, 100, 20, 0.32), inset 0 1px 0 rgba(255, 255, 255, 0.25) !important;
    }

    .stButton > button[kind="primary"]:hover {
        background-color: #F07121 !important;
        transform: translateY(-2px) !important;
        box-shadow: 0 12px 26px rgba(227, 100, 20, 0.42), inset 0 1px 0 rgba(255, 255, 255, 0.3) !important;
    }

    [data-testid="stMetric"] {
        display: flex !important;
        flex-direction: column !important;
        align-items: center !important;
        text-align: center !important;
        background-color: var(--bg-surface) !important;
        border: 1px solid var(--border-subtle) !important;
        border-top: 2px solid var(--accent-primary) !important;
        border-radius: 14px !important;
        padding: 16px 14px !important;
        box-shadow: var(--shadow-md) !important;
        transition: transform 0.22s ease, box-shadow 0.22s ease !important;
    }

    [data-testid="stMetric"]:hover {
        transform: translateY(-3px) !important;
        box-shadow: var(--shadow-lg) !important;
        border-top-color: var(--accent-warm) !important;
    }

    [data-testid="stMetricLabel"],
    [data-testid="stMetricLabel"] p {
        font-family: "Marcellus", serif !important;
        font-size: 0.72rem !important;
        font-weight: 600 !important;
        text-transform: uppercase !important;
        letter-spacing: 0.035em !important;
        color: var(--text-muted) !important;
        white-space: normal !important;
        overflow: visible !important;
        text-overflow: clip !important;
        align-items: center !important;
        text-align: center !important;
    }

    [data-testid="stMetricLabel"] {
        display: flex !important;
        justify-content: center !important;
        width: 100% !important;
    }

    [data-testid="stMetricValue"],
    [data-testid="stMetricDelta"] {
        align-items: center !important;
        text-align: center !important;
        width: 100% !important;
    }

    [data-testid="stMetricValue"] {
        display: flex !important;
        justify-content: center !important;
    }

    [data-testid="stMetricDelta"] {
        display: flex !important;
        justify-content: center !important;
    }

    [data-testid="stMetricValue"],
    [data-testid="stMetricValue"] div {
        font-family: "Cormorant Garamond", Georgia, serif !important;
        font-variant-numeric: tabular-nums !important;
        font-size: clamp(0.95rem, 1.35vw, 1.45rem) !important;
        font-weight: 700 !important;
        color: var(--text-main) !important;
        white-space: nowrap !important;
        overflow: visible !important;
        text-overflow: clip !important;
    }

    [data-testid="stTable"] table {
        width: 100% !important;
        border-collapse: separate !important;
        border-spacing: 0 !important;
        background-color: var(--bg-surface) !important;
        border: 1px solid var(--border-subtle) !important;
        border-radius: 14px !important;
        overflow: hidden !important;
        box-shadow: var(--shadow-lg) !important;
        font-family: "Cormorant Garamond", Georgia, serif !important;
        font-variant-numeric: tabular-nums !important;
    }

    [data-testid="stTable"] thead th {
        background-color: var(--bg-header-table) !important;
        color: var(--text-muted) !important;
        font-size: 0.78rem !important;
        font-weight: 700 !important;
        text-transform: uppercase !important;
        letter-spacing: 0.05em !important;
        padding: 12px 14px !important;
        border-bottom: 2px solid var(--accent-primary) !important;
        box-shadow: 0 4px 10px rgba(0, 0, 0, 0.35) !important;
        position: relative !important;
        z-index: 2 !important;
    }

    [data-testid="stTable"] tbody td {
        color: var(--text-main) !important;
        padding: 10px 14px !important;
        border-bottom: 1px solid rgba(54, 70, 72, 0.45) !important;
        font-size: 0.88rem !important;
    }

    [data-testid="stTable"] tbody tr:nth-child(odd) td {
        background-color: var(--bg-surface) !important;
    }

    [data-testid="stTable"] tbody tr:nth-child(even) td {
        background-color: rgba(20, 27, 28, 0.42) !important;
    }

    [data-testid="stTable"] tbody tr:hover td {
        background-color: rgba(14, 124, 107, 0.18) !important;
    }

    [data-testid="stDataFrame"],
    [data-testid="stPlotlyChart"] {
        background-color: var(--bg-surface) !important;
        border: 1px solid var(--border-subtle) !important;
        border-radius: 14px !important;
        padding: 8px !important;
        box-shadow: var(--shadow-md) !important;
    }

    [data-testid="stDataFrame"],
    [data-testid="stDataEditor"] {
        --gdg-font-family: "Cormorant Garamond", Georgia, serif;
        font-family: "Cormorant Garamond", Georgia, serif !important;
        font-variant-numeric: tabular-nums !important;
    }

    /* ====== ALINEACIÓN DE COLUMNAS EN M1 TARIFARIO ====== */
    div[data-testid="stHorizontalBlock"]:has(> [data-testid="stColumn"] h4) {
        column-gap: 1.75rem !important;
    }

    div[data-testid="stHorizontalBlock"] [data-testid="stColumn"] h3,
    div[data-testid="stHorizontalBlock"] [data-testid="stColumn"] h4,
    div[data-testid="stHorizontalBlock"] [data-testid="stColumn"] [data-testid="stHeadingWithActionElements"]:has(h3),
    div[data-testid="stHorizontalBlock"] [data-testid="stColumn"] [data-testid="stHeadingWithActionElements"]:has(h4) {
        min-height: 4.2rem !important;
        display: flex !important;
        align-items: flex-end !important;
        margin-bottom: 0.4rem !important;
    }

    div[data-testid="stHorizontalBlock"] [data-testid="stColumn"] h3,
    div[data-testid="stHorizontalBlock"] [data-testid="stColumn"] h4 {
        line-height: 1.15 !important;
        padding-bottom: 0 !important;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

CACHE_DIR = "cache_local"
os.makedirs(CACHE_DIR, exist_ok=True)


def _preparar_para_parquet(df: pd.DataFrame) -> pd.DataFrame:
    """Convierte columnas object mixtas a string para evitar errores de PyArrow al guardar Parquet."""
    df_out = df.copy()
    for col in df_out.select_dtypes(include=["object"]).columns:
        df_out[col] = df_out[col].where(df_out[col].isna(), df_out[col].astype(str))
    return df_out


def _guardar_checkpoint():
    """Guarda en disco el estado de M1 y M2 para sobrevivir a reinicios de PowerShell."""
    try:
        # M1 (diccionarios y grillas)
        if st.session_state.get("tarifas_calculadas"):
            with open(os.path.join(CACHE_DIR, "m1_state.pkl"), "wb") as f:
                pickle.dump(
                    {
                        "grillas_tarifas": st.session_state.get("grillas_tarifas"),
                        "diccionarios_ttr": st.session_state.get("diccionarios_ttr"),
                    },
                    f,
                )

        # M2 (DataFrames procesados en Parquet)
        if st.session_state.get("bases_cargadas"):
            for key in ["df_dggi_dom", "df_dggi_tar", "nom_gt", "nom_ts", "tarifas_ns"]:
                df = st.session_state.get(key)
                if df is not None and isinstance(df, pd.DataFrame):
                    _preparar_para_parquet(df).to_parquet(
                        os.path.join(CACHE_DIR, f"{key}.parquet"), index=False
                    )
        return True
    except Exception as e:
        st.sidebar.error(f"Error al guardar checkpoint: {e}")
        return False


def _cargar_checkpoint():
    """Restaura desde disco el último estado guardado de M1 y M2."""
    cargado = False
    try:
        m1_path = os.path.join(CACHE_DIR, "m1_state.pkl")
        if os.path.exists(m1_path):
            with open(m1_path, "rb") as f:
                m1_data = pickle.load(f)
            st.session_state["grillas_tarifas"] = m1_data["grillas_tarifas"]
            st.session_state["diccionarios_ttr"] = m1_data["diccionarios_ttr"]
            st.session_state["tarifas_calculadas"] = True
            cargado = True

        claves_m2 = ["df_dggi_dom", "df_dggi_tar", "nom_gt", "nom_ts", "tarifas_ns"]
        existen_todos = all(os.path.exists(os.path.join(CACHE_DIR, f"{k}.parquet")) for k in claves_m2)
        if existen_todos:
            for k in claves_m2:
                st.session_state[k] = pd.read_parquet(os.path.join(CACHE_DIR, f"{k}.parquet"))
            st.session_state["bases_cargadas"] = True
            cargado = True
        return cargado
    except Exception as e:
        st.sidebar.error(f"Error al cargar checkpoint: {e}")
        return False


def _check_login() -> bool:
    if st.session_state.get("autenticado", False):
        return True

    user_ok = st.secrets.get("auth_user", "admin")
    pass_ok = st.secrets.get("auth_password", "ttr2026")

    st.title("🔐 Acceso — Sistema TTR_ARIA")
    st.caption("Ingresá tus credenciales para acceder a la consola de liquidación, histórico y tableros.")
    with st.form("form_login"):
        u = st.text_input("Usuario")
        p = st.text_input("Contraseña", type="password")
        enviar = st.form_submit_button("Ingresar", type="primary")
        if enviar:
            if u == user_ok and p == pass_ok:
                st.session_state["autenticado"] = True
                st.rerun()
            else:
                st.error("Usuario o contraseña incorrectos.")
    return False


if not _check_login():
    st.stop()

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
    st.title("Parámetros del período")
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

    df_hist_side = m5_historico_ingesta.cargar_historico()
    st.write(f"{'✅' if not df_hist_side.empty else '⬜'} **M5:** Histórico ({len(df_hist_side['periodo'].unique()) if not df_hist_side.empty else 0} períodos)")

    st.divider()
    st.subheader("💾 Respaldo Local (Checkpoint)")
    c_save, c_load = st.columns(2)
    with c_save:
        if st.button("Guardar M1/M2", width="stretch", disabled=not (st.session_state["tarifas_calculadas"] or st.session_state["bases_cargadas"])):
            if _guardar_checkpoint():
                st.success("Guardado")
    with c_load:
        hay_cache = os.path.exists(os.path.join(CACHE_DIR, "m1_state.pkl")) or os.path.exists(os.path.join(CACHE_DIR, "df_dggi_dom.parquet"))
        if st.button("Cargar último", width="stretch", disabled=not hay_cache):
            if _cargar_checkpoint():
                st.success("Restaurado")
                st.rerun()

    st.divider()
    if st.button("Cerrar sesión", width="stretch"):
        st.session_state["autenticado"] = False
        st.rerun()

st.title("Sistema de Cálculo y Determinación de TTR, ATS y Boleto Estudiantil")
st.caption(f"Período activo: **{mes_etiqueta}** | Resolución **{resolucion}** | Archivo salida: **{mes_archivo}**")

tab1, tab2, tab3, tab4, tab5, tab6, tab7 = st.tabs([
    "1. Grillas Tarifarias",
    "2. Ingesta y Auditoría ATS",
    "3. Clasificación TTR y Planilla Web",
    "4. Determinación BE, TMP y Control",
    "5. Consolidación Histórica",
    "6. Tableros de Control",
    "7. Histórico de Compensaciones",
])
with tab1:
    m1_tarifario.render()
with tab2:
    m2_ingesta_ats.render()
with tab3:
    m3_matcheo_ttr.render()
with tab4:
    m4_be_tmp.render()
with tab5:
    m5_historico_ingesta.render()
with tab6:
    m6_tableros_ttr.render()
with tab7:
    m7_historico_liquidacion.render()
