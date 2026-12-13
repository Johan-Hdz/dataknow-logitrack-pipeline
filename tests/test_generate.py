"""Pruebas del generador de datos sintéticos (Fase 1).

Se ejecutan sobre una muestra al 1 % de las tablas de hechos para que tarden segundos.
"""

import hashlib
import importlib.util
import json
from pathlib import Path

import pandas as pd
import pytest

RAIZ = Path(__file__).resolve().parents[1]
DIR_GEN = RAIZ / "data-generation"

spec = importlib.util.spec_from_file_location("generate", DIR_GEN / "generate.py")
generate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(generate)

ESCALA = 0.01


def ejecutar(destino: Path) -> dict:
    cfg = generate.cargar_config(DIR_GEN / "config.yaml")
    seeds = generate.cargar_seeds(DIR_GEN / "seeds")
    return generate.Generador(cfg, seeds, escala=ESCALA).ejecutar(destino)


@pytest.fixture(scope="module")
def salida(tmp_path_factory) -> Path:
    destino = tmp_path_factory.mktemp("salida")
    ejecutar(destino)
    return destino


@pytest.fixture(scope="module")
def datos(salida) -> dict:
    return {
        "manifiesto": json.loads((salida / "_manifiesto.json").read_text(encoding="utf-8")),
        "GEO_ZONAS": pd.read_csv(salida / "GEO_ZONAS.csv"),
        "CLI_REMITENTES": pd.read_csv(salida / "CLI_REMITENTES.csv"),
        "OPE_CONDUCTORES": pd.read_csv(salida / "OPE_CONDUCTORES.csv"),
        "TMS_ENVIOS": pd.read_csv(salida / "TMS_ENVIOS.csv", dtype=str),
        "GPS_RUTAS": pd.read_parquet(salida / "GPS_RUTAS.parquet"),
        "CAL_DESTINATARIOS": pd.read_json(salida / "CAL_DESTINATARIOS.jsonl", lines=True),
        "DIR_NOVEDADES": pd.read_json(salida / "DIR_NOVEDADES.jsonl", lines=True),
    }


def ids_anomalos(manifiesto: dict, tabla: str) -> set[int]:
    return {i for a in manifiesto["anomalias"].values() if a["tabla"] == tabla for i in a["ids"]}


def huella(directorio: Path) -> dict[str, str]:
    return {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(directorio.iterdir())
    }


def test_config_proporciones_suman_uno():
    cfg = generate.cargar_config(DIR_GEN / "config.yaml")
    bloques = [
        cfg["horarios"]["recepcion_por_hora"],
        cfg["zonas"]["tip_zona"],
        cfg["remitentes"]["segmento"],
        cfg["remitentes"]["sla_entrega_horas"],
        cfg["conductores"]["tip_vehiculo"],
        cfg["conductores"]["tip_doc"],
        cfg["envios"]["tip_paquete"],
        cfg["calificaciones"]["puntaje_1_5"],
        cfg["calificaciones"]["canal"],
    ]
    for bloque in bloques:
        assert sum(bloque.values()) == pytest.approx(1.0)


def test_reproducible_con_la_misma_semilla(salida, tmp_path):
    ejecutar(tmp_path)
    assert huella(tmp_path) == huella(salida)


def test_al_menos_dos_formatos(datos):
    formatos = {t["formato"] for t in datos["manifiesto"]["tablas"].values()}
    assert len(formatos) >= 2


def test_volumenes(datos):
    cfg = generate.cargar_config(DIR_GEN / "config.yaml")
    for tabla in generate.DIMENSIONES:
        assert len(datos[tabla]) == cfg["volumenes"][tabla]
    for tabla in generate.HECHOS:
        assert len(datos[tabla]) >= round(cfg["volumenes"][tabla] * ESCALA)


def test_integridad_referencial_en_datos_base(datos):
    m = datos["manifiesto"]
    tms = datos["TMS_ENVIOS"].astype(
        {"id_envio": int, "cond_id": int, "id_zona_destino": int, "id_remitente": int}
    )
    base = tms[~tms["id_envio"].isin(ids_anomalos(m, "TMS_ENVIOS"))]
    assert base["cond_id"].isin(datos["OPE_CONDUCTORES"]["cond_id"]).all()
    assert base["id_zona_destino"].isin(datos["GEO_ZONAS"]["id_zona"]).all()
    assert base["id_remitente"].isin(datos["CLI_REMITENTES"]["id_remitente"]).all()
    assert datos["GPS_RUTAS"]["cond_id"].isin(datos["OPE_CONDUCTORES"]["cond_id"]).all()

    cal = datos["CAL_DESTINATARIOS"]
    cal_base = cal[~cal["id_calificacion"].isin(ids_anomalos(m, "CAL_DESTINATARIOS"))]
    assert cal_base["id_envio"].isin(tms["id_envio"]).all()
    nov = datos["DIR_NOVEDADES"]
    nov_base = nov[~nov["id_novedad"].isin(ids_anomalos(m, "DIR_NOVEDADES"))]
    assert nov_base["id_envio"].isin(tms["id_envio"]).all()


def test_nulos_controlados_cerca_del_5_por_ciento(datos):
    cfg = generate.cargar_config(DIR_GEN / "config.yaml")
    for tabla, columnas in cfg["nulos"]["columnas"].items():
        for col in columnas:
            assert 0.02 <= datos[tabla][col].isna().mean() <= 0.09, f"{tabla}.{col}"


def test_al_menos_tres_anomalias(datos):
    con_filas = [k for k, a in datos["manifiesto"]["anomalias"].items() if a["filas"] > 0]
    assert len(con_filas) >= 3


def test_tasa_de_entregas_fallidas(datos):
    tms = datos["TMS_ENVIOS"]
    cerrados = tms[tms["estado_final"] != "En tránsito"]
    tasa = (cerrados["estado_final"] == "Devuelto al remitente").mean()
    assert tasa == pytest.approx(0.143, abs=0.02)
