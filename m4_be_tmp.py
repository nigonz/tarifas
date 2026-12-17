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


def _generar_excels_m4(be_, agrupado_be, tmp_gt, tmp_linea, tmp_inp):
    """Genera los dos archivos Excel una sola vez y devuelve sus bytes."""
    buf_be = io.BytesIO()
    with pd.ExcelWriter(buf_be, engine="openpyxl") as writer:
        be_.to_excel(writer, sheet_name="LiquidacionNL_DGGI", index=False)
        agrupado_be.to_excel(writer, sheet_name="Resumen_x_Linea", index=False)

    buf_tmp = io.BytesIO()
    with pd.ExcelWriter(buf_tmp, engine="openpyxl") as writer:
        tmp_gt.to_excel(writer, sheet_name="Por_Grupo_Tarifario", index=False)
        tmp_linea.to_excel(writer, sheet_name="Por_ID_Linea", index=False)
        tmp_inp.to_excel(writer, sheet_name="Solo_INP", index=False)

    return buf_be.getvalue(), buf_tmp.getvalue()


def render():
    st.subheader("4. Rama B: Boleto Estudiantil (BE), Tarifa Media Ponderada y Health Check")

    if not st.session_state["bases_cargadas"]:
        st.info("⚠️ Cargá primero las bases del mes en el **Módulo 2 (Ingesta & Auditoría ATS)**.")
        return

    if st.button("🧮 Calcular Boleto Estudiantil, TMP y Health Check", type="primary", width="stretch"):
        with st.spinner("Calculando compensaciones s/IVA, TMP y preparando descargas..."):
            be_, agrupado_be, tmp_gt, tmp_linea, tmp_inp = _ejecutar_rama_b(
                st.session_state["df_dggi_tar"],
                st.session_state["nom_ts"],
                st.session_state["tarifas_ns"],
                st.session_state["cfg"],
            )
            bytes_be, bytes_tmp = _generar_excels_m4(be_, agrupado_be, tmp_gt, tmp_linea, tmp_inp)

            st.session_state["df_be_procesado"] = be_
            st.session_state["agrupado_be"] = agrupado_be
            st.session_state["tmp_resultados"] = (tmp_gt, tmp_linea, tmp_inp)
            st.session_state["m4_excel_be"] = bytes_be
            st.session_state["m4_excel_tmp"] = bytes_tmp

    if st.session_state["df_be_procesado"] is not None:
        be_ = st.session_state["df_be_procesado"]
        agrupado_be = st.session_state["agrupado_be"]
        tmp_gt, tmp_linea, tmp_inp = st.session_state["tmp_resultados"]
        cfg = st.session_state["cfg"]

        # Si ya estaba calculado de antes pero faltaban los bytes en memoria, los genera una sola vez
        if "m4_excel_be" not in st.session_state or "m4_excel_tmp" not in st.session_state:
            with st.spinner("Preparando archivos de descarga..."):
                bytes_be, bytes_tmp = _generar_excels_m4(be_, agrupado_be, tmp_gt, tmp_linea, tmp_inp)
                st.session_state["m4_excel_be"] = bytes_be
                st.session_state["m4_excel_tmp"] = bytes_tmp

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
            f"{fmt_int(len(df_nulos_impacto))} filas",
            delta=f"{fmt_int(df_nulos_impacto['CANTIDAD_USOS'].sum())} usos",
            delta_color="off" if len(df_nulos_impacto) == 0 else "inverse",
        )

        # Control de BE negativo y Contrato 830
        mask_be_neg = be_["COMP. BE s/IVA"] < 0
        mask_830 = pd.to_numeric(be_["CONTRATO"], errors="coerce") == 830
        st.caption(
            f"Registros con `COMP. BE s/IVA < 0`: **{fmt_int(mask_be_neg.sum())}** | "
            f"Contrato 830 detectado: **{fmt_int(mask_830.sum())}** filas ({fmt_ars(be_.loc[mask_830, 'COMP. BE s/IVA'].sum())})"
        )

        if len(df_nulos_impacto) > 0:
            with st.expander("⚠️ Detalle de ramales con MIN_PLENA nulo que liquidan BE"):
                df_nulos_fmt = (
                    df_nulos_impacto.groupby(["PROVINCIA", "GRUPO_TARIFARIO", "Linea SILAS DNGFF", "RAMAL", "CONTRATO"], dropna=False)["CANTIDAD_USOS"]
                    .sum().reset_index().sort_values("CANTIDAD_USOS", ascending=False)
                )
                df_nulos_fmt["CANTIDAD_USOS"] = df_nulos_fmt["CANTIDAD_USOS"].map(fmt_int)
                st.dataframe(df_nulos_fmt, width="stretch", hide_index=True)

        c_tmp, c_desc = st.columns([2, 1])
        with c_tmp:
            st.markdown("#### 📈 Tarifa Media Ponderada por Grupo Tarifario")
            tmp_gt_fmt = tmp_gt.copy()
            tmp_gt_fmt["TarifaMediaPonderada"] = tmp_gt_fmt["TarifaMediaPonderada"].map(fmt_ars)
            st.dataframe(tmp_gt_fmt, width="stretch", hide_index=True)

        with c_desc:
            st.markdown("#### 📥 Descargas Rama B")
            st.download_button(
                label=f"⬇️ LiquidacionNL_DGGI_{cfg['MES_ARCHIVO']}.xlsx",
                data=st.session_state["m4_excel_be"],
                file_name=f"LiquidacionNL_DGGI_{cfg['MES_ARCHIVO']}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                width="stretch",
            )

            st.download_button(
                label=f"⬇️ tarifa_media_ponderada_{cfg['MES_ARCHIVO']}.xlsx",
                data=st.session_state["m4_excel_tmp"],
                file_name=f"tarifa_media_ponderada_{cfg['MES_ARCHIVO']}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                width="stretch",
            )
