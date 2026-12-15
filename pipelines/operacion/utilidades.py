# Databricks notebook source
# MAGIC %md
# MAGIC # Utilidades de operación (paso 4.2)
# MAGIC
# MAGIC Código común de los notebooks del pipeline; cada uno lo carga con
# MAGIC `%run ../operacion/utilidades`.
# MAGIC
# MAGIC - **Parámetros:** `entorno`, `id_lote` (RunId del pipeline maestro), `inicio_utc` y
# MAGIC   `simular_fallo` (solo para pruebas).
# MAGIC - **Tareas independientes:** `Ejecutor` captura el error de una tarea, lo registra en
# MAGIC   `operaciones.err_pipeline`, omite solo las que dependen de ella y sigue con las demás.
# MAGIC - **Estado para Data Factory:** cada notebook deja su resultado en
# MAGIC   `operaciones/estado_tareas/<id_lote>/<tarea>.json`. Data Factory solo recibe de Databricks
# MAGIC   un mensaje genérico ("Workload failed"); con este archivo la alerta lleva el error real.

# COMMAND ----------

import json
import re
import uuid
from datetime import UTC, datetime

# "-" significa "sin valor": los parámetros de los jobs no pueden quedar vacíos
for nombre, defecto in [("entorno", "dev"), ("id_lote", "-"), ("inicio_utc", "-")]:
    dbutils.widgets.text(nombre, defecto)
dbutils.widgets.text("simular_fallo", "-")


def parametro(nombre: str) -> str:
    valor = dbutils.widgets.get(nombre).strip()
    return "" if valor == "-" else valor


ENTORNO = parametro("entorno")
ID_LOTE = parametro("id_lote") or f"manual-{uuid.uuid4()}"
INICIO_UTC = parametro("inicio_utc")
SIMULAR_FALLO = parametro("simular_fallo")
CATALOGO = f"logitrack_{ENTORNO}"
S, G, OPS = f"{CATALOGO}.silver", f"{CATALOGO}.gold", f"{CATALOGO}.operaciones"
INICIO = datetime.now(UTC)

# El lote forma parte de rutas y consultas: solo letras, números y guiones (RunId o manual-<uuid>)
assert re.fullmatch(r"[A-Za-z0-9-]+", ID_LOTE), f"id_lote inválido: {ID_LOTE}"

# Data Factory escribe DATETIME2 (hora de Bogotá sin zona) como instante UTC en Parquet.
# Con la sesión en UTC, el valor de pared se conserva y se guarda como TIMESTAMP_NTZ.
spark.conf.set("spark.sql.session.timeZone", "UTC")


def ruta(contenedor: str) -> str:
    fila = spark.sql(f"DESCRIBE EXTERNAL LOCATION el_{contenedor}_{ENTORNO}").collect()[0]
    return fila["url"].rstrip("/") + "/"


OPERACIONES = ruta("operaciones")
EJECUTADO_POR = spark.sql("SELECT current_user()").first()[0]
print(f"Lote {ID_LOTE} · catálogo {CATALOGO} · identidad {EJECUTADO_POR}")

# COMMAND ----------

ESQUEMA_ERRORES = (
    "id_lote string, capa string, tabla string, clave_registro string, regla string, "
    "motivo string, registro_original string, fecha_utc timestamp"
)

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {OPS}.err_pipeline (
    id_lote STRING, capa STRING, tabla STRING, clave_registro STRING, regla STRING,
    motivo STRING, registro_original STRING, fecha_utc TIMESTAMP
) COMMENT 'Tabla de errores del pipeline: registros rechazados y fallos de actividades'
""")


def resumir(error: BaseException, maximo: int = 400) -> str:
    """Mensaje en una línea: los errores de Spark traen el plan de ejecución completo."""
    lineas = [x.strip() for x in str(error).splitlines() if x.strip()]
    return f"{type(error).__name__}: {' '.join(lineas[:2])}"[:maximo]


def registrar_fallo(capa: str, tarea: str, mensaje: str) -> None:
    """Fallo de una tarea completa en la misma tabla que los registros rechazados."""
    fila = (ID_LOTE, capa, tarea, None, "FALLO_TAREA", mensaje, None, datetime.now(UTC))
    spark.createDataFrame([fila], ESQUEMA_ERRORES).write.mode("append").saveAsTable(
        f"{OPS}.err_pipeline"
    )


def publicar_estado(tarea: str, estado: str, mensaje: str = "", reintentar=True, **datos) -> None:
    """Resultado de la tarea para Data Factory. Todos los valores van como texto: la actividad
    Lookup infiere los tipos y un número sin decimales cambiaría de tipo entre ejecuciones."""
    contenido = {
        "tarea": tarea,
        "estado": estado,
        "mensaje": mensaje,
        "reintentable": "SI" if reintentar else "NO",
        "id_lote": ID_LOTE,
        "duracion_s": str(int((datetime.now(UTC) - INICIO).total_seconds())),
        "ejecutado_por": EJECUTADO_POR,
        "fin_utc": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        **{k: str(v) for k, v in datos.items()},
    }
    dbutils.fs.put(
        f"{OPERACIONES}estado_tareas/{ID_LOTE}/{tarea}.json",
        json.dumps(contenido, ensure_ascii=False),
        True,
    )


class Ejecutor:
    """Ejecuta tareas en orden sin que el fallo de una detenga las independientes."""

    def __init__(self, capa: str):
        self.capa = capa
        self.estados: dict[str, str] = {}
        self.mensajes: dict[str, str] = {}

    def ejecutar(self, tarea: str, funcion, depende=()) -> None:
        bloqueos = [d for d in depende if self.estados.get(d, "OK") != "OK"]
        if bloqueos:
            self.estados[tarea] = "OMITIDA"
            self.mensajes[tarea] = f"depende de {', '.join(bloqueos)}"
            registrar_fallo(self.capa, tarea, f"Tarea omitida: {self.mensajes[tarea]}")
        else:
            try:
                if SIMULAR_FALLO and tarea.lower() == SIMULAR_FALLO.lower():
                    raise RuntimeError(f"Fallo simulado en {tarea} (parámetro simular_fallo)")
                funcion()
                self.estados[tarea] = "OK"
            except Exception as error:  # se captura todo: las demás tareas deben continuar
                self.estados[tarea] = "ERROR"
                self.mensajes[tarea] = resumir(error)
                registrar_fallo(self.capa, tarea, self.mensajes[tarea])
        detalle = f" · {self.mensajes[tarea]}" if tarea in self.mensajes else ""
        print(f"[{self.estados[tarea]}] {tarea}{detalle}")

    def cerrar(self, notebook: str, **datos) -> None:
        """Publica el resultado y termina en error si alguna tarea falló, para que la
        orquestación reintente, no avance a la capa siguiente y notifique."""
        fallidas = [t for t, e in self.estados.items() if e == "ERROR"]
        omitidas = [t for t, e in self.estados.items() if e == "OMITIDA"]
        correctas = sum(e == "OK" for e in self.estados.values())
        conteo = {"correctas": correctas, "fallidas": len(fallidas), "omitidas": len(omitidas)}
        if not fallidas:
            publicar_estado(notebook, "OK", **conteo, **datos)
            return
        mensaje = " | ".join(f"{t}: {self.mensajes[t]}" for t in fallidas)
        if omitidas:
            mensaje += f" | Omitidas por dependencia: {', '.join(omitidas)}"
        mensaje += f" | Correctas: {correctas} de {len(self.estados)}"
        publicar_estado(notebook, "ERROR", mensaje, **conteo, **datos)
        raise RuntimeError(mensaje)
