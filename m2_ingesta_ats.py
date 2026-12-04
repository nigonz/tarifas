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
        try:
            with st.spinner("Leyendo hojas de Excel en memoria..."):
                st.session_state["df_dggi_dom"] = pd.read_excel(f_dggi, sheet_name="Resumen_Tarifario_Dominio", engine="openpyxl")
                st.session_state["df_dggi_tar"] = pd.read_excel(f_dggi, sheet_name="Resumen_Tarifario", engine="openpyxl")

                # Detección flexible de Base00 / Base01 / primera hoja en Tarifas NNSS
                xls_tar = pd.ExcelFile(f_tarifas, engine="openpyxl")
                hoja_tar = next(
                    (s for s in xls_tar.sheet_names if s.strip().lower().replace(" ", "") in ["base00", "base01", "tarifas"]),
                    xls_tar.sheet_names[0],
                )
                st.session_state["tarifas_ns"] = pd.read_excel(xls_tar, sheet_name=hoja_tar)

                st.session_state["ttr_reso"] = pd.read_excel(f_ttr_reso, sheet_name="TTR", engine="openpyxl")
                st.session_state["ttr_sgii"] = pd.read_excel(f_ttr_reso, sheet_name="SGII", engine="openpyxl")
                st.session_state["nom_gt"] = pd.read_excel(f_nom_gt, engine="openpyxl")
                st.session_state["nom_ts"] = pd.read_excel(f_nom_ts, engine="openpyxl")
                st.session_state["bases_cargadas"] = True
                st.success(f"✅ Bases cargadas correctamente (hoja de tarifas leída: '{hoja_tar}').")
        except Exception as e:
            st.error(f"❌ Error al leer los archivos: {e}")
            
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
