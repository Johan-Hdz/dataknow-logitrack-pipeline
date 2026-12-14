"""Carga los archivos generados en la base fuente SQL Server (Fase 1).

- Lee CSV, JSON Lines y Parquet por lotes (memoria acotada aunque haya 2 M de filas).
- Toma los nombres y tipos de columna de INFORMATION_SCHEMA: el DDL de sql/ es la
  única fuente de verdad del esquema.
- Convierte cada valor al tipo de Python que espera la columna (int, Decimal, date,
  time, datetime, str) y valida longitudes, rangos y nulos antes de enviar.
- Inserta con pyodbc y fast_executemany.
- Idempotente: cada tabla se vacía (TRUNCATE) y se carga dentro de una transacción;
  si algo falla, la tabla queda como estaba.

Destinos:
- local (Fase 1): SQL Server Express con autenticación de Windows; servidor y base en .env.
- azure (Fase 2): Azure SQL Database solo con Entra ID. El token se pide a la sesión de
  Azure CLI (az account get-access-token): no hay usuario ni contraseña en el código.

Uso (desde la raíz del repositorio):
    python data-generation/load.py
    python data-generation/load.py --tablas GEO_ZONAS CLI_REMITENTES
    python data-generation/load.py --destino azure --servidor <fqdn> --crear-tablas
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import re
import shutil
import struct
import subprocess
import sys
import time
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import yaml
from dotenv import load_dotenv

LOG = logging.getLogger("load")

DIR_BASE = Path(__file__).resolve().parent
RAIZ = DIR_BASE.parent
ORDEN = (
    "GEO_ZONAS",
    "CLI_REMITENTES",
    "OPE_CONDUCTORES",
    "TMS_ENVIOS",
    "GPS_RUTAS",
    "CAL_DESTINATARIOS",
    "DIR_NOVEDADES",
)
TAM_LOTE = 50_000

# Atributo de pyodbc/ODBC para entregar un token de Entra ID en lugar de usuario y contraseña
SQL_COPT_SS_ACCESS_TOKEN = 1256
RECURSO_AZURE_SQL = "https://database.windows.net/"
# Errores de Azure SQL mientras una base serverless sale de la autopausa
ERRORES_REANUDACION = ("40613", "40197", "40501", "HYT00", "08001")

TIPOS_ENTEROS = {"tinyint": (0, 255), "smallint": (-32768, 32767), "int": (-(2**31), 2**31 - 1),
                 "bigint": (-(2**63), 2**63 - 1), "bit": (0, 1)}  # fmt: skip
TIPOS_TEXTO = {"char", "varchar", "nchar", "nvarchar"}


class DatoInvalidoError(ValueError):
    """Un valor no cabe en la columna de destino."""


# =============================================================================
# Esquema
# =============================================================================


class Columna:
    def __init__(
        self, nombre: str, tipo: str, nulable: bool, longitud=None, precision=None, escala=None
    ):
        self.nombre = nombre
        self.tipo = tipo.lower()
        self.nulable = nulable
        self.longitud = longitud
        self.precision = precision
        self.escala = escala

    def __repr__(self) -> str:
        return f"Columna({self.nombre}, {self.tipo})"


def esquema_sql(cursor, tabla: str) -> list[Columna]:
    cursor.execute(
        """
        SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, CHARACTER_MAXIMUM_LENGTH,
               NUMERIC_PRECISION, NUMERIC_SCALE
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = ?
        ORDER BY ORDINAL_POSITION
        """,
        tabla,
    )
    filas = cursor.fetchall()
    if not filas:
        raise RuntimeError(
            f"La tabla dbo.{tabla} no existe. Ejecuta antes sql/02_create_tables.sql."
        )
    return [Columna(r[0], r[1], r[2] == "YES", r[3], r[4], r[5]) for r in filas]


# =============================================================================
# Lectura por lotes
# =============================================================================


def leer_lotes(ruta: Path, tam: int = TAM_LOTE) -> Iterator[pd.DataFrame]:
    """Devuelve el archivo en lotes; los valores quedan como texto o tipos nativos."""
    sufijo = ruta.suffix.lower()
    if sufijo == ".csv":
        yield from pd.read_csv(
            ruta, dtype=str, keep_default_na=False, na_values=[""], encoding="utf-8", chunksize=tam
        )
    elif sufijo == ".jsonl":
        yield from pd.read_json(ruta, lines=True, dtype=False, convert_dates=False, chunksize=tam)
    elif sufijo == ".parquet":
        for lote in pq.ParquetFile(ruta).iter_batches(batch_size=tam):
            yield lote.to_pandas()
    else:
        raise ValueError(f"Formato no soportado: {ruta.name}")


# =============================================================================
# Conversión de tipos
# =============================================================================


def _texto(v) -> str:
    """Representación de texto estable para cualquier valor leído."""
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def convertir(valores: pd.Series, col: Columna) -> list:
    """Convierte una columna al tipo de Python que espera SQL Server y la valida."""
    nulos = valores.isna().to_numpy()
    if not col.nulable and nulos.any():
        raise DatoInvalidoError(f"{col.nombre}: {int(nulos.sum())} nulos en una columna NOT NULL")
    salida = [None] * len(valores)
    crudos = valores.to_numpy(dtype=object)
    t = col.tipo
    for i, (v, nulo) in enumerate(zip(crudos, nulos, strict=True)):
        if nulo:
            continue
        try:
            if t in TIPOS_ENTEROS:
                x = int(Decimal(_texto(v)))
                lo, hi = TIPOS_ENTEROS[t]
                if not lo <= x <= hi:
                    raise DatoInvalidoError(f"{x} fuera del rango de {t}")
            elif t == "decimal":
                x = Decimal(_texto(v)).quantize(Decimal(1).scaleb(-col.escala))
                if len(x.as_tuple().digits) > col.precision:
                    raise DatoInvalidoError(f"{x} no cabe en decimal({col.precision},{col.escala})")
            elif t == "date":
                x = dt.date.fromisoformat(_texto(v)[:10])
            elif t == "time":
                x = dt.time.fromisoformat(_texto(v)[:8])
            elif t in ("datetime2", "datetime"):
                x = dt.datetime.fromisoformat(_texto(v)[:19])
            elif t in TIPOS_TEXTO:
                x = str(v)
                if col.longitud not in (None, -1) and len(x) > col.longitud:
                    raise DatoInvalidoError(f"'{x[:30]}…' excede {t}({col.longitud})")
            else:
                raise DatoInvalidoError(f"tipo {t} no soportado")
        except DatoInvalidoError as e:
            raise DatoInvalidoError(f"{col.nombre}, fila {i}: {e}") from None
        except (ValueError, ArithmeticError) as e:
            raise DatoInvalidoError(
                f"{col.nombre}, fila {i}: valor {v!r} inválido para {t} ({e})"
            ) from None
        salida[i] = x
    return salida


def preparar_lote(lote: pd.DataFrame, columnas: list[Columna]) -> list[tuple]:
    faltan = [c.nombre for c in columnas if c.nombre not in lote.columns]
    if faltan:
        raise DatoInvalidoError(f"Columnas del DDL ausentes en el archivo: {faltan}")
    datos = [convertir(lote[c.nombre], c) for c in columnas]
    return list(zip(*datos, strict=True))


# =============================================================================
# Carga
# =============================================================================


def cadena_conexion() -> str:
    """Conexión local (Fase 1) con autenticación de Windows."""
    load_dotenv(RAIZ / ".env")
    driver = os.getenv("SQL_DRIVER", "ODBC Driver 18 for SQL Server")
    servidor = os.getenv("SQL_SERVER", "localhost")
    base = os.getenv("SQL_DATABASE", "logitrack_source")
    confiar = os.getenv("SQL_TRUST_SERVER_CERTIFICATE", "yes")
    return (
        f"DRIVER={{{driver}}};SERVER={servidor};DATABASE={base};"
        f"Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate={confiar};"
    )


def cadena_conexion_azure(servidor: str, base: str) -> str:
    """Conexión a Azure SQL: cifrada y validando el certificado; sin credenciales en la cadena."""
    load_dotenv(RAIZ / ".env")
    driver = os.getenv("SQL_DRIVER", "ODBC Driver 18 for SQL Server")
    return (
        f"DRIVER={{{driver}}};SERVER=tcp:{servidor},1433;DATABASE={base};"
        "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=60;"
    )


def token_entra_id() -> bytes:
    """Pide a Azure CLI un token para Azure SQL y lo empaqueta como lo espera el driver ODBC."""
    az = shutil.which("az")
    if az is None:
        raise RuntimeError("No se encontró Azure CLI (az). Instálalo y ejecuta az login.")
    token = subprocess.run(
        [az, "account", "get-access-token", "--resource", RECURSO_AZURE_SQL,
         "--query", "accessToken", "-o", "tsv"],
        capture_output=True, text=True, check=True,
    ).stdout.strip()  # fmt: skip
    datos = token.encode("utf-16-le")
    return struct.pack(f"<I{len(datos)}s", len(datos), datos)


def conectar(destino: str, servidor: str | None, base: str, intentos: int = 5):
    """Abre la conexión; en Azure reintenta mientras la base serverless sale de la pausa."""
    import pyodbc  # se importa aquí para que las pruebas no requieran el driver ODBC

    if destino == "local":
        return pyodbc.connect(cadena_conexion(), autocommit=False)
    if not servidor:
        raise RuntimeError("Falta --servidor o la variable AZURE_SQL_SERVER.")
    for intento in range(1, intentos + 1):
        try:
            return pyodbc.connect(
                cadena_conexion_azure(servidor, base),
                attrs_before={SQL_COPT_SS_ACCESS_TOKEN: token_entra_id()},
                autocommit=False,
            )
        except pyodbc.Error as error:
            if intento == intentos or not any(c in str(error) for c in ERRORES_REANUDACION):
                raise
            LOG.warning(
                "La base se está reanudando (intento %d/%d); espero 20 s", intento, intentos
            )
            time.sleep(20)
    raise RuntimeError("No se pudo conectar")


def lotes_sql(texto: str) -> list[str]:
    """Divide un script T-SQL en lotes por las líneas GO, como hacen sqlcmd y SSMS."""
    partes = re.split(r"^\s*GO\s*;?\s*$", texto, flags=re.IGNORECASE | re.MULTILINE)
    return [p.strip() for p in partes if p.strip()]


def ejecutar_script(conexion, ruta: Path) -> None:
    """Ejecuta un script .sql lote por lote dentro de una transacción."""
    cursor = conexion.cursor()
    try:
        for lote in lotes_sql(ruta.read_text(encoding="utf-8")):
            cursor.execute(lote)
            while cursor.nextset():  # consume los resultados intermedios
                pass
        conexion.commit()
    except Exception:
        conexion.rollback()
        raise
    LOG.info("Script ejecutado: %s", ruta.relative_to(RAIZ))


def cargar_tabla(conexion, tabla: str, ruta: Path) -> dict:
    cursor = conexion.cursor()
    columnas = esquema_sql(cursor, tabla)
    nombres = ", ".join(c.nombre for c in columnas)
    marcadores = ", ".join(["?"] * len(columnas))
    sql = f"INSERT INTO dbo.{tabla} ({nombres}) VALUES ({marcadores})"

    t0 = time.perf_counter()
    leidas = 0
    try:
        cursor.execute(f"TRUNCATE TABLE dbo.{tabla}")
        cursor.fast_executemany = True
        for lote in leer_lotes(ruta):
            filas = preparar_lote(lote, columnas)
            cursor.executemany(sql, filas)
            leidas += len(filas)
            LOG.info("  %-18s %9d filas", tabla, leidas)
        conexion.commit()
    except Exception:
        conexion.rollback()
        raise
    cursor.execute(f"SELECT COUNT_BIG(*) FROM dbo.{tabla}")
    en_base = int(cursor.fetchone()[0])
    return {"tabla": tabla, "archivo": ruta.name, "leidas": leidas, "en_base": en_base,
            "segundos": round(time.perf_counter() - t0, 1)}  # fmt: skip


def main() -> int:
    load_dotenv(RAIZ / ".env")  # antes del parser: AZURE_SQL_SERVER puede venir de .env
    parser = argparse.ArgumentParser(description="Carga los datos generados en logitrack_source.")
    parser.add_argument("--config", type=Path, default=DIR_BASE / "config.yaml")
    parser.add_argument(
        "--entrada", type=Path, default=None, help="Directorio con los archivos generados"
    )
    parser.add_argument("--tablas", nargs="*", choices=ORDEN, default=list(ORDEN))
    parser.add_argument(
        "--destino", choices=("local", "azure"), default="local",
        help="local: SQL Server Express (Fase 1); azure: Azure SQL con Entra ID (Fase 2)",
    )  # fmt: skip
    parser.add_argument(
        "--servidor", default=os.getenv("AZURE_SQL_SERVER"),
        help="FQDN del servidor de Azure SQL (terraform output -raw sql_servidor_fqdn)",
    )  # fmt: skip
    parser.add_argument("--base", default=os.getenv("AZURE_SQL_DATABASE", "logitrack_source"))
    parser.add_argument(
        "--crear-tablas", action="store_true",
        help="Ejecuta sql/02_create_tables.sql antes de cargar (vuelve a crear las tablas)",
    )  # fmt: skip
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S"
    )
    with open(args.config, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    entrada = args.entrada or (args.config.parent / cfg["salida"]["directorio"])
    formatos = cfg["salida"]["formatos"]

    rutas = {t: entrada / f"{t}.{formatos[t]}" for t in args.tablas}
    faltantes = [str(r) for r in rutas.values() if not r.exists()]
    if faltantes:
        LOG.error(
            "No existen los archivos %s. Ejecuta antes data-generation/generate.py.", faltantes
        )
        return 1

    import pyodbc  # se importa aquí para que las pruebas no requieran el driver ODBC

    t0 = time.perf_counter()
    resultados = []
    conexion = conectar(args.destino, args.servidor, args.base)
    try:
        LOG.info("Conectado a %s (%s)", conexion.getinfo(pyodbc.SQL_SERVER_NAME), args.destino)
        if args.crear_tablas:
            ejecutar_script(conexion, RAIZ / "sql" / "02_create_tables.sql")
        for tabla in [t for t in ORDEN if t in args.tablas]:
            LOG.info("Cargando %s desde %s", tabla, rutas[tabla].name)
            resultados.append(cargar_tabla(conexion, tabla, rutas[tabla]))
    finally:
        conexion.close()

    LOG.info("%-18s %10s %10s %8s  %s", "Tabla", "Leídas", "En base", "Seg", "Estado")
    ok = True
    for r in resultados:
        coincide = r["leidas"] == r["en_base"]
        ok &= coincide
        estado = "OK" if coincide else "DIFERENCIA"
        LOG.info(
            "%-18s %10d %10d %8.1f  %s",
            r["tabla"],
            r["leidas"],
            r["en_base"],
            r["segundos"],
            estado,
        )
    LOG.info("Carga terminada en %.1f s", time.perf_counter() - t0)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
