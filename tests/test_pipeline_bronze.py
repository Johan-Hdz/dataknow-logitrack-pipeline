"""Pruebas del pipeline Bronze de Data Factory (sin conexión a Azure)."""

import importlib.util
import json
import re
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
DIR_BRONZE = RAIZ / "pipelines" / "bronze"
TABLAS_FUENTE = {
    "GEO_ZONAS",
    "CLI_REMITENTES",
    "OPE_CONDUCTORES",
    "TMS_ENVIOS",
    "GPS_RUTAS",
    "CAL_DESTINATARIOS",
    "DIR_NOVEDADES",
}


def _generador():
    spec = importlib.util.spec_from_file_location(
        "generar_pipeline", DIR_BRONZE / "generar_pipeline.py"
    )
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


def _actividades(lista):
    """Recorre las actividades, incluidas las anidadas en ForEach e IfCondition."""
    for actividad in lista:
        yield actividad
        props = actividad.get("typeProperties", {})
        for clave in ("activities", "ifTrueActivities", "ifFalseActivities"):
            yield from _actividades(props.get(clave, []))


def test_json_versionado_coincide_con_el_generador():
    """El JSON que despliega Terraform es exactamente el que produce el script."""
    versionado = json.loads((DIR_BRONZE / "pl_bronze_ingesta.json").read_text(encoding="utf-8"))
    assert versionado == _generador().PIPELINE, (
        "Ejecuta python pipelines/bronze/generar_pipeline.py"
    )


def test_cubre_las_7_tablas_de_la_fuente():
    tablas = set(_generador().TABLAS)
    assert tablas == TABLAS_FUENTE


def test_copia_agrega_las_3_columnas_de_auditoria():
    consulta = _generador().SQL_COPIA
    for columna in ("_fecha_ingesta_utc", "_sistema_fuente", "_id_lote"):
        assert f"AS {columna}" in consulta


def test_ventana_incremental_acotada_por_ambos_lados():
    consulta = _generador().SQL_COPIA
    assert "fec_modificacion >" in consulta
    assert "fec_modificacion <=" in consulta


def test_nombres_de_actividad_unicos_y_validos():
    actividades = list(_actividades(_generador().PIPELINE["properties"]["activities"]))
    nombres = [a["name"] for a in actividades]
    assert len(nombres) == len(set(nombres))
    # Data Factory: hasta 55 caracteres, sin . + ? / < > * % & : \
    for nombre in nombres:
        assert len(nombre) <= 55
        assert not re.search(r"[.+?/<>*%&:\\]", nombre)


def test_dependencias_apuntan_a_actividades_del_mismo_nivel():
    def revisar(lista):
        nombres = {a["name"] for a in lista}
        for actividad in lista:
            for dep in actividad.get("dependsOn", []):
                assert dep["activity"] in nombres, f"{actividad['name']} -> {dep['activity']}"
            props = actividad.get("typeProperties", {})
            for clave in ("activities", "ifTrueActivities", "ifFalseActivities"):
                if clave in props:
                    revisar(props[clave])

    revisar(_generador().PIPELINE["properties"]["activities"])
