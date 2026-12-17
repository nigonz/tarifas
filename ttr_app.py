import streamlit as st
import m1_tarifario
import m2_ingesta_ats
import m3_matcheo_ttr
import m4_be_tmp
import m5_historico_ingesta
import m6_tableros_ttr

st.set_page_config(
    page_title="Sistema TTR & Compensaciones",
    page_icon="🚌",
    layout="wide",
)


def _check_login() -> bool:
    if st.session_state.get("autenticado", False):
        return True

    user_ok = st.secrets.get("auth_user", "admin")
    pass_ok = st.secrets.get("auth_password", "ttr2026")

    st.title("🔐 Acceso — Sistema TTR_ARIA")
    st.caption("Ingresá tus credenciales para acceder al histórico, tableros y liquidaciones.")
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

# Inicialización de estado para M1–M4
defaults = {
    "tarifas_calculadas": False,
    "bases_cargadas": False,
    "df_dggi_dom": None,
    "df_ttr_procesado": None,
    "df_web_procesado": None,
}
for k, v in defaults.items():
    if k not in st.session_state:
        st.session_state[k] = v

with st.sidebar:
    st.markdown("### 🚌 Sistema TTR_ARIA")
    if st.button("Cerrar sesión", use_container_width=True):
        st.session_state["autenticado"] = False
        st.rerun()

tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs([
    "1️⃣ Motor de Tarifas",
    "2️⃣ Ingesta ATS/ITG",
    "3️⃣ Matcheo TTR",
    "4️⃣ BE & TMP",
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
