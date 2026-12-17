import streamlit as st
import m1_tarifario, m2_ingesta_ats, m3_matcheo_ttr, m4_be_tmp
import m5_historico_ingesta, m6_tableros_ttr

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

    df_hist_side = m5_historico_ingesta.cargar_historico()
    st.write(f"{'✅' if not df_hist_side.empty else '⬜'} **M5:** Histórico ({len(df_hist_side['periodo'].unique()) if not df_hist_side.empty else 0} períodos)")

    st.divider()
    if st.button("Cerrar sesión", use_container_width=True):
        st.session_state["autenticado"] = False
        st.rerun()

st.title("🚌 Consola de Liquidación TTR, ATS y Boleto Estudiantil")
st.caption(f"Período activo: **{mes_etiqueta}** | Resolución **{resolucion}** | Archivo salida: **{mes_archivo}**")

tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs([
    "1️⃣ Motor de Tarifas",
    "2️⃣ Ingesta & Auditoría ATS",
    "3️⃣ Rama A: Matcheo TTR & Web",
    "4️⃣ Rama B: BE, TMP & Health Check",
    "5️⃣ Carga Histórico",
    "6️⃣ Tableros TTR",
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
