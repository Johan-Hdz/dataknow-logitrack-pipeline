"""Pruebas del script de carga sin SQL Server.

El esquema se toma del DDL versionado (sql/02_create_tables.sql), el mismo que
crea las tablas. Si un archivo generado no cabe en él (columna faltante, nulo en
NOT NULL, texto demasiado largo, número fuera de rango), la prueba falla antes
de llegar a la base.
"""

import re
from decimal import Decimal

import pandas as pd
import pytest
from conftest import DIR_GEN, RAIZ, load

DDL = (RAIZ / "sql" / "02_create_tables.sql").read_text(encoding="utf-8")


def esquema_ddl(tabla: str) -> list:
    cuerpo = re.search(rf"CREATE TABLE dbo\.{tabla} \((.*?)\n\);", DDL, re.S).group(1)
    columnas = []
    patron = r"^\s{4}(\w+)\s+(\w+)(?:\(([\d, ]+)\))?\s+(NOT NULL|NULL)"
    for nombre, tipo, args, nulo in re.findall(patron, cuerpo, re.M):
        tipo = tipo.lower()
        valores = [int(x) for x in args.split(",")] if args else []
        longitud = valores[0] if tipo in load.TIPOS_TEXTO else None
        precision, escala = valores if tipo == "decimal" else (None, None)
        columnas.append(load.Columna(nombre, tipo, nulo == "NULL", longitud, precision, escala))
    return columnas


def ruta_de(muestra, tabla: str):
    formatos = load.yaml.safe_load((DIR_GEN / "config.yaml").read_text(encoding="utf-8"))["salida"][
        "formatos"
    ]
    return muestra / f"{tabla}.{formatos[tabla]}"


@pytest.mark.parametrize("tabla", load.ORDEN)
def test_columnas_del_archivo_coinciden_con_el_ddl(muestra, tabla):
    columnas_ddl = {c.nombre for c in esquema_ddl(tabla)}
    lote = next(load.leer_lotes(ruta_de(muestra, tabla), tam=10))
    assert set(lote.columns) == columnas_ddl


@pytest.mark.parametrize("tabla", load.ORDEN)
def test_todas_las_filas_caben_en_el_ddl(muestra, tabla):
    columnas = esquema_ddl(tabla)
    total = 0
    for lote in load.leer_lotes(ruta_de(muestra, tabla)):
        filas = load.preparar_lote(lote, columnas)
        total += len(filas)
    assert total > 0


def test_conversion_por_tipo():
    casos = [
        (load.Columna("a", "int", False), "42", 42),
        (load.Columna("a", "bigint", False), 100000001.0, 100000001),
        (
            load.Columna("a", "decimal", False, precision=14, escala=2),
            "32000.0",
            Decimal("32000.00"),
        ),
        (load.Columna("a", "date", False), "2025-12-01", pd.Timestamp("2025-12-01").date()),
        (load.Columna("a", "time", False), "07:09:25", pd.Timestamp("2000-01-01 07:09:25").time()),
        (
            load.Columna("a", "datetime2", False),
            "2025-12-01 19:00:00",
            pd.Timestamp("2025-12-01 19:00").to_pydatetime(),
        ),
        (load.Columna("a", "nvarchar", False, longitud=20), "Bogotá", "Bogotá"),
    ]
    for columna, entrada, esperado in casos:
        assert load.convertir(pd.Series([entrada]), columna) == [esperado]


@pytest.mark.parametrize(
    ("columna", "valor"),
    [
        (load.Columna("a", "tinyint", False), "300"),
        (load.Columna("a", "nvarchar", False, longitud=3), "abcd"),
        (load.Columna("a", "decimal", False, precision=3, escala=2), "12.5"),
        (load.Columna("a", "int", False), None),
        (load.Columna("a", "date", False), "no-es-fecha"),
    ],
)
def test_conversion_rechaza_valores_invalidos(columna, valor):
    with pytest.raises(load.DatoInvalidoError):
        load.convertir(pd.Series([valor], dtype=object), columna)


def test_lotes_sql_divide_por_go():
    texto = (
        "SET NOCOUNT ON;\nGO\nCREATE TABLE t (a INT);\n  go  \nSELECT 1; -- GOTO no divide\nGO;\n"
    )
    assert load.lotes_sql(texto) == [
        "SET NOCOUNT ON;",
        "CREATE TABLE t (a INT);",
        "SELECT 1; -- GOTO no divide",
    ]


def test_ddl_real_tiene_lotes():
    lotes = load.lotes_sql((RAIZ / "sql" / "02_create_tables.sql").read_text(encoding="utf-8"))
    assert len(lotes) > 7
    assert not any(lote.upper() == "GO" for lote in lotes)


@pytest.mark.parametrize("script", sorted((RAIZ / "sql").glob("*.sql")), ids=lambda p: p.name)
def test_comentarios_de_bloque_bien_cerrados(script):
    # Un "*/" dentro de un comentario (por ejemplo "fec_*/hra_*") lo cierra antes de tiempo:
    # sqlcmd solo muestra el error y sigue, pero load.py se detiene.
    texto = script.read_text(encoding="utf-8")
    assert texto.count("/*") == texto.count("*/")
    for numero, linea in enumerate(texto.splitlines(), start=1):
        if "*/" in linea:
            assert linea.rstrip().endswith("*/"), f"línea {numero}: {linea.strip()}"
