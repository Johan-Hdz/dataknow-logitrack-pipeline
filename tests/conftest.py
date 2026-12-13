"""Fixtures compartidas: carga de módulos de data-generation y una muestra generada."""

import importlib.util
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
DIR_GEN = RAIZ / "data-generation"
ESCALA = 0.01


def importar(nombre: str):
    spec = importlib.util.spec_from_file_location(nombre, DIR_GEN / f"{nombre}.py")
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


generate = importar("generate")
load = importar("load")


def generar(destino: Path) -> dict:
    cfg = generate.cargar_config(DIR_GEN / "config.yaml")
    seeds = generate.cargar_seeds(DIR_GEN / "seeds")
    return generate.Generador(cfg, seeds, escala=ESCALA).ejecutar(destino)


@pytest.fixture(scope="session")
def muestra(tmp_path_factory) -> Path:
    """Muestra al 1 % de las tablas de hechos, generada una sola vez por sesión."""
    destino = tmp_path_factory.mktemp("muestra")
    generar(destino)
    return destino
