import json
import os
import pandas as pd
import streamlit as st

CARPETA_PUBLICADA = os.path.join(os.path.dirname(__file__), "datos_publicados")


def _preparar_para_parquet(df: pd.DataFrame) -> pd.DataFrame:
    df_out = df.copy()
    for col in df_out.select_dtypes(include=["object"]).columns:
        df_out[col] = df_out[col].where(df_out[col].isna(), df_out[col].astype(str))
    return df_out


def guardar_publicacion(hojas_dict: dict, kpis: dict, periodo: str):
    """Guarda los DataFrames resumidos en .parquet y los KPIs en meta.json."""
    os.makedirs(CARPETA_PUBLICADA, exist_ok=True)
    hojas_guardadas = []

    for nombre, df in hojas_dict.items():
        if isinstance(df, pd.DataFrame) and not df.empty:
            ruta = os.path.join(CARPETA_PUBLICADA, f"{nombre}.parquet")
            _preparar_para_parquet(df).to_parquet(ruta, engine="pyarrow", index=False)
            hojas_guardadas.append(nombre)

    meta = {
        "periodo": periodo,
        "hojas": hojas_guardadas,
        "kpis": kpis,
    }
    with open(os.path.join(CARPETA_PUBLICADA, "meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)
def cargar_publicacion():
    """Lee la última liquidación publicada en disco. Devuelve (hojas, kpis, meta) o (None, None, None)."""
    ruta_meta = os.path.join(CARPETA_PUBLICADA, "meta.json")
    if not os.path.exists(ruta_meta):
        return None, None, None

    with open(ruta_meta, "r", encoding="utf-8") as f:
        meta = json.load(f)

    hojas = {}
    for nombre in meta.get("hojas", []):
        ruta = os.path.join(CARPETA_PUBLICADA, f"{nombre}.parquet")
        if os.path.exists(ruta):
            hojas[nombre] = pd.read_parquet(ruta, engine="pyarrow")

    return hojas, meta.get("kpis", {}), meta
