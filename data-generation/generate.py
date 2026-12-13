"""Generador de datos sintéticos de LogiTrack (Fase 1).

Produce las 7 tablas fuente del Escenario D con:
- semilla fija (misma semilla y misma configuración = mismos archivos),
- distribuciones realistas y estacionalidad,
- integridad referencial en los datos base,
- ~5 % de nulos controlados en columnas no críticas,
- 11 anomalías intencionales documentadas (A1 a A11),
- salida en CSV, JSON Lines y Parquet.

Todos los parámetros viven en config.yaml y los catálogos en seeds/.

Uso (desde la raíz del repositorio):
    python data-generation/generate.py
    python data-generation/generate.py --escala 0.01   # muestra rápida (solo tablas de hechos)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import time
from pathlib import Path

import holidays
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from faker import Faker

LOG = logging.getLogger("generate")

DIR_BASE = Path(__file__).resolve().parent
SEG_DIA = 86_400
SEG_HORA = 3_600

DIMENSIONES = ("GEO_ZONAS", "CLI_REMITENTES", "OPE_CONDUCTORES")
HECHOS = ("TMS_ENVIOS", "GPS_RUTAS", "CAL_DESTINATARIOS", "DIR_NOVEDADES")
COLUMNAS_FECHA = {"fec_ingreso", "fec_recepcion", "fec_intento1", "fec_intento2", "fec_ruta"}

BARRIOS = (
    "Las Palmas",
    "El Rosal",
    "Los Pinos",
    "La Esperanza",
    "San Rafael",
    "Santa Inés",
    "El Recreo",
    "La Paz",
    "Los Almendros",
    "Bellavista",
    "Buenos Aires",
    "El Carmen",
    "La Victoria",
    "San Antonio",
    "Santa Lucía",
    "El Bosque",
    "La Primavera",
    "Los Ángeles",
    "Primero de Mayo",
    "El Jardín",
    "Villa del Sol",
    "La Floresta",
    "San José",
    "El Prado",
    "Los Laureles",
    "La Granja",
    "El Porvenir",
    "Las Américas",
    "Santa Fe",
    "La Pradera",
)

COMENTARIOS = {
    "malo": (
        "El paquete no llegó a tiempo",
        "Marcaron intento fallido y yo estaba en casa",
        "El conductor no tocó la puerta",
        "Llegó con la caja golpeada",
        "Demasiada demora",
    ),
    "regular": (
        "Llegó, pero tarde",
        "Servicio regular",
        "Llegó bien pero sin aviso previo",
        "Tuve que llamar para preguntar por el pedido",
    ),
    "bueno": (
        "Excelente servicio",
        "Muy puntual",
        "El conductor fue muy amable",
        "Todo perfecto, gracias",
        "Entrega rápida y segura",
        "Llegó antes de lo esperado",
    ),
}

DESCRIPCIONES_NOVEDAD = {
    "REPROG": ("Destinatario solicita nueva fecha de entrega", "Cliente pide entrega en la tarde"),
    "DIR_ACT": ("Se corrige el número de apartamento", "Destinatario actualiza la dirección"),
    "CONT_FALL": ("No contesta el teléfono registrado", "Número de contacto fuera de servicio"),
    "PAQ_DAN": ("Caja con golpes visibles", "Empaque roto en bodega"),
    "RECL": ("Remitente reclama por demora", "Destinatario reporta intento no realizado"),
    "RETEN": (
        "Paquete retenido por validación de dirección",
        "Pendiente de verificación en bodega",
    ),
    "DEV_REM": (
        "Se devuelve al remitente tras dos intentos fallidos",
        "Devolución autorizada por el remitente",
    ),
}


# =============================================================================
# Utilidades
# =============================================================================


def cargar_config(ruta: Path) -> dict:
    with open(ruta, encoding="utf-8") as f:
        return yaml.safe_load(f)


def cargar_seeds(directorio: Path) -> dict[str, pd.DataFrame]:
    return {p.stem: pd.read_csv(p, encoding="utf-8") for p in sorted(directorio.glob("*.csv"))}


def repartir(total: int, pesos) -> np.ndarray:
    """Reparte un entero en partes proporcionales a los pesos (mayor residuo)."""
    pesos = np.asarray(pesos, dtype=float)
    if total <= 0 or pesos.sum() <= 0:
        return np.zeros(len(pesos), dtype=np.int64)
    cuota = pesos / pesos.sum() * total
    base = np.floor(cuota).astype(np.int64)
    faltan = total - base.sum()
    if faltan > 0:
        orden = np.argsort(-(cuota - base), kind="stable")
        base[orden[:faltan]] += 1
    return base


def formatear_hora(col: pd.Series) -> pd.Series:
    """Timedelta desde medianoche -> 'HH:MM:SS' (None si es nulo)."""
    seg = col.dt.total_seconds()
    salida = pd.Series(None, index=col.index, dtype=object)
    v = seg[seg.notna()].astype(np.int64)
    salida[v.index] = [f"{x // 3600:02d}:{x % 3600 // 60:02d}:{x % 60:02d}" for x in v.to_numpy()]
    return salida


def a_segundos(fecha) -> np.int64:
    return np.datetime64(fecha, "s").astype(np.int64)


def inicio_dia(ts: np.ndarray) -> np.ndarray:
    return ts - np.mod(ts, SEG_DIA)


def hora_del_dia(ts: np.ndarray) -> np.ndarray:
    return np.mod(ts, SEG_DIA) / SEG_HORA


# =============================================================================
# Generador
# =============================================================================


class Generador:
    def __init__(self, cfg: dict, seeds: dict[str, pd.DataFrame], escala: float = 1.0):
        self.cfg = cfg
        self.seeds = seeds
        self.rng = np.random.default_rng(cfg["semilla"])
        self.fake = Faker("es_CO")
        self.fake.seed_instance(cfg["semilla"])

        vol = cfg["volumenes"]
        self.vol = {t: int(vol[t]) for t in DIMENSIONES}
        self.vol.update({t: max(1, int(round(vol[t] * escala))) for t in HECHOS})

        f = cfg["fechas"]
        self.ini = a_segundos(f["inicio"])
        self.fin = a_segundos(f["fin"]) + SEG_DIA  # fin exclusivo: 00:00 del día siguiente
        self.fundacion = a_segundos(f["fundacion_empresa"])
        self.dias = np.arange(
            np.datetime64(f["inicio"], "D"),
            np.datetime64(f["fin"], "D") + np.timedelta64(1, "D"),
            dtype="datetime64[D]",
        )
        anios = range(int(str(f["inicio"])[:4]) - 1, int(str(f["fin"])[:4]) + 2)
        self.festivos = np.array(
            sorted(holidays.Colombia(years=anios).keys()), dtype="datetime64[D]"
        )

        self.tablas: dict[str, pd.DataFrame] = {}
        self.anomalias: dict[str, dict] = {}

    # ----------------------------------------------------------------- helpers
    def elegir(self, opciones: dict, n: int) -> np.ndarray:
        claves = list(opciones.keys())
        pesos = np.array(list(opciones.values()), dtype=float)
        return np.array(claves, dtype=object)[
            self.rng.choice(len(claves), size=n, p=pesos / pesos.sum())
        ]

    def categorica_por_fila(self, pesos: np.ndarray) -> np.ndarray:
        """Elige una categoría por fila con pesos distintos en cada fila."""
        acum = np.cumsum(pesos / pesos.sum(axis=1, keepdims=True), axis=1)
        u = self.rng.random((len(pesos), 1))
        return np.minimum((u > acum).sum(axis=1), pesos.shape[1] - 1)

    @staticmethod
    def calibrar(pesos: np.ndarray, objetivo: np.ndarray, iteraciones: int = 20) -> np.ndarray:
        """Escala las columnas para que la proporción global sea la del objetivo.

        Conserva las diferencias entre filas (señales) y devuelve la distribución
        total a la del catálogo (por ejemplo, 41/27/18/9/5 % en causas de fallo).
        """
        pesos = pesos.copy()
        for _ in range(iteraciones):
            marginal = (pesos / pesos.sum(axis=1, keepdims=True)).mean(axis=0)
            pesos *= objetivo / marginal
        return pesos

    def ajustar_horario(self, ts: np.ndarray) -> np.ndarray:
        """Lleva un intento a la franja [inicio, fin); si cae fuera, al día siguiente."""
        h_ini = self.cfg["horarios"]["intento_hora_inicio"]
        h_fin = self.cfg["horarios"]["intento_hora_fin"]
        ts = ts.copy()
        h = hora_del_dia(ts)
        temprano = h < h_ini
        ts[temprano] = (
            inicio_dia(ts[temprano])
            + h_ini * SEG_HORA
            + self.rng.integers(0, SEG_HORA, temprano.sum())
        )
        tarde = h >= h_fin
        ts[tarde] = (
            inicio_dia(ts[tarde])
            + SEG_DIA
            + h_ini * SEG_HORA
            + self.rng.integers(0, 3 * SEG_HORA, tarde.sum())
        )
        return ts

    def antes_de_inicio(self, n: int) -> np.ndarray:
        """Marcas de modificación para dimensiones: el año previo a la ventana."""
        return self.ini - self.rng.integers(SEG_DIA, 365 * SEG_DIA, n)

    # ----------------------------------------------------------- dimensiones
    def generar_zonas(self) -> None:
        cfg = self.cfg["zonas"]
        ciudades = self.seeds["ciudades"]
        n = self.vol["GEO_ZONAS"]
        por_ciudad = repartir(n, ciudades["peso_operacion"])
        id_ciudad = np.repeat(ciudades["id_ciudad"].to_numpy(), por_ciudad)
        idx_ciudad = np.repeat(np.arange(len(ciudades)), por_ciudad)
        consecutivo = np.concatenate([np.arange(1, k + 1) for k in por_ciudad])

        tip_zona = self.elegir(cfg["tip_zona"], n)
        peso_rel = (ciudades["peso_operacion"] / ciudades["peso_operacion"].max()).to_numpy()[
            idx_ciudad
        ]
        ajuste = pd.Series(tip_zona).map(
            {"Comercial": 0.5, "Mixta": 0.3, "Industrial": 0.2, "Residencial": -0.2}
        )
        trafico = 2.0 + 2.0 * peso_rel + ajuste.to_numpy() + self.rng.normal(0, 0.6, n)
        trafico = np.clip(trafico, cfg["nivel_trafico"]["min"], cfg["nivel_trafico"]["max"]).round(
            2
        )

        d = cfg["distancia_bodega_km"]
        distancia = np.clip(
            self.rng.lognormal(d["media_log"], d["sigma_log"], n), d["min"], d["max"]
        ).round(2)
        disp = cfg["dispersion_centroide_grados"]
        lat = (ciudades["latitud"].to_numpy()[idx_ciudad] + self.rng.normal(0, disp, n)).round(6)
        lon = (ciudades["longitud"].to_numpy()[idx_ciudad] + self.rng.normal(0, disp, n)).round(6)
        nombres = ciudades["nombre_ciudad"].to_numpy()[idx_ciudad]
        barrios = np.array(BARRIOS, dtype=object)[self.rng.integers(0, len(BARRIOS), n)]

        self.tablas["GEO_ZONAS"] = pd.DataFrame(
            {
                "id_zona": np.arange(1, n + 1),
                "nom_zona": [
                    f"Zona {c} {k:03d}" for c, k in zip(nombres, consecutivo, strict=True)
                ],
                "id_ciudad": id_ciudad,
                "barrio_referencia": barrios,
                "latitud_centroide": lat,
                "longitud_centroide": lon,
                "nivel_trafico_prom": trafico,
                "tip_zona": tip_zona,
                "distancia_bodega_km": distancia,
                "fec_modificacion": self.antes_de_inicio(n),
            }
        )
        # Atributos internos (no se escriben)
        self.zona_ciudad = idx_ciudad
        self.zona_dificil = trafico >= self.cfg["senales"]["zonas_dificiles"]["nivel_trafico_min"]
        self.zona_peso = self.rng.lognormal(0, 0.5, n)  # unas zonas reciben más envíos que otras

    def generar_remitentes(self) -> None:
        cfg = self.cfg["remitentes"]
        n = self.vol["CLI_REMITENTES"]
        segmento = self.elegir(cfg["segmento"], n)
        variantes = (
            self.seeds["segmentos_cliente"].groupby("segmento")["variante_fuente"].apply(list)
        )
        tipo_cliente = np.array([self._variante(variantes[s]) for s in segmento], dtype=object)
        ciudades = self.seeds["ciudades"]
        ciudad = ciudades["nombre_ciudad"].to_numpy()[
            self.rng.choice(
                len(ciudades), n, p=ciudades["peso_operacion"] / ciudades["peso_operacion"].sum()
            )
        ]
        sla = self.elegir(cfg["sla_entrega_horas"], n).astype(int)
        activo = self.rng.random(n) < cfg["proporcion_activos"]
        participacion = self.rng.pareto(cfg["concentracion_envios"]["alfa"], n) + 1
        participacion[~activo] *= 0.3

        self.tablas["CLI_REMITENTES"] = pd.DataFrame(
            {
                "id_remitente": np.arange(1, n + 1),
                "razon_social": [self.fake.company() for _ in range(n)],
                "tipo_cliente": tipo_cliente,
                "ciudad_principal": ciudad,
                "sla_entrega_horas": sla.astype(str).astype(object),
                "penalidad_porc": self.rng.uniform(
                    cfg["penalidad_porc"]["min"], cfg["penalidad_porc"]["max"], n
                ).round(2),
                "activo": activo.astype(int),
                "fec_modificacion": self.antes_de_inicio(n),
            }
        )
        self.rem_segmento = segmento
        self.rem_participacion = participacion / participacion.sum()

    def _variante(self, opciones: list) -> str:
        """El primer valor del catálogo es la forma canónica (70 %); el resto, variantes."""
        if len(opciones) == 1 or self.rng.random() < 0.7:
            return opciones[0]
        return opciones[1 + self.rng.integers(0, len(opciones) - 1)]

    def generar_conductores(self) -> None:
        cfg = self.cfg["conductores"]
        n = self.vol["OPE_CONDUCTORES"]
        ciudades = self.seeds["ciudades"]
        por_ciudad = repartir(n, ciudades["peso_operacion"])
        idx_ciudad = np.repeat(np.arange(len(ciudades)), por_ciudad)

        # Zona asignada: una zona de su ciudad
        zona = np.empty(n, dtype=np.int64)
        for c in range(len(ciudades)):
            zonas_c = np.flatnonzero(self.zona_ciudad == c) + 1
            sel = idx_ciudad == c
            zona[sel] = self.rng.choice(zonas_c, sel.sum())

        categoria = self.elegir(cfg["tip_vehiculo"], n)
        variantes = (
            self.seeds["tipos_vehiculo"]
            .groupby("categoria", sort=False)["variante_fuente"]
            .apply(list)
        )
        tip_vehiculo = np.array([self._variante(variantes[c]) for c in categoria], dtype=object)

        tip_doc = self.elegir(cfg["tip_doc"], n)
        num_doc = self.rng.integers(10_000_000, 1_999_999_999, n)
        doc_hash = [
            hashlib.sha256(f"{t}{d}".encode()).hexdigest()
            for t, d in zip(tip_doc, num_doc, strict=True)
        ]

        habilidad = self.rng.normal(0, 1, n)  # latente: rendimiento del conductor
        cal = cfg["calific_promedio_acum"]
        calific = np.clip(
            cal["media"] + cal["desviacion"] * (0.6 * habilidad + 0.8 * self.rng.normal(0, 1, n)),
            cal["min"],
            cal["max"],
        ).round(2)

        desde = a_segundos(cfg["fec_ingreso_desde"])
        ingreso = desde + self.rng.integers(0, self.ini - 30 * SEG_DIA - desde, n)
        activo = self.rng.random(n) < cfg["proporcion_activos"]
        # Los inactivos se retiraron en algún momento de la ventana
        retiro = np.where(
            activo, np.iinfo(np.int64).max, self.rng.integers(self.ini + 30 * SEG_DIA, self.fin, n)
        )

        nombres = [self.fake.first_name() for _ in range(n)]
        apellidos = [f"{self.fake.last_name()} {self.fake.last_name()}" for _ in range(n)]

        self.tablas["OPE_CONDUCTORES"] = pd.DataFrame(
            {
                "cond_id": np.arange(1, n + 1),
                "nomb_cond": nombres,
                "apell_cond": apellidos,
                "tip_doc": tip_doc,
                "num_doc_hash": doc_hash,
                "fec_ingreso": ingreso,
                "id_ciudad_base": ciudades["id_ciudad"].to_numpy()[idx_ciudad],
                "tip_vehiculo": tip_vehiculo,
                "cod_zona_asignada": zona,
                "activo": activo.astype(int),
                "calific_promedio_acum": calific,
                "fec_modificacion": self.antes_de_inicio(n),
            }
        )
        sospechoso = np.zeros(n, dtype=bool)
        k = int(round(n * self.cfg["senales"]["conductores_sospechosos"]["proporcion"]))
        sospechoso[self.rng.choice(n, k, replace=False)] = True

        self.cond_ciudad = idx_ciudad
        self.cond_categoria = categoria
        self.cond_habilidad = habilidad
        self.cond_retiro = retiro
        self.cond_sospechoso = sospechoso

    # ------------------------------------------------------------------ envíos
    def factores_diarios(self) -> np.ndarray:
        est = self.cfg["estacionalidad"]
        meses = pd.DatetimeIndex(self.dias).month.to_numpy()
        pico = np.isin(meses, est["meses_pico"])
        factor = np.where(pico, est["factor_pico"], 1.0)
        # Rampa lineal en los días previos a cada inicio de temporada alta
        inicios = np.flatnonzero(pico & ~np.r_[False, pico[:-1]])
        rampa = est["dias_rampa"]
        for i in inicios:
            for k in range(1, rampa + 1):
                j = i - k
                if j < 0 or pico[j]:
                    break
                factor[j] = max(
                    factor[j], 1 + (est["factor_pico"] - 1) * (rampa - k + 1) / (rampa + 1)
                )
        dia_semana = (self.dias.astype(np.int64) + 3) % 7  # 0 = lunes
        mult = np.ones(len(self.dias))
        mult[dia_semana == 6] = est["factor_domingo"]
        festivo = np.isin(self.dias, self.festivos)
        mult[festivo] = np.minimum(mult[festivo], est["factor_festivo"])
        self.dia_pico = pico
        return factor * mult

    def generar_envios(self) -> None:
        cfg_e = self.cfg["envios"]
        cfg_h = self.cfg["horarios"]
        n = self.vol["TMS_ENVIOS"]
        rng = self.rng

        # 1. Recepción: volumen diario estacional y hora con pico antes del corte
        por_dia = repartir(n, self.factores_diarios())
        dia_idx = np.repeat(np.arange(len(self.dias)), por_dia)
        horas = self.elegir({int(h): p for h, p in cfg_h["recepcion_por_hora"].items()}, n).astype(
            np.int64
        )
        rec = self.ini + dia_idx * SEG_DIA + horas * SEG_HORA + rng.integers(0, SEG_HORA, n)
        orden = np.argsort(rec, kind="stable")
        rec, dia_idx = rec[orden], dia_idx[orden]

        # 2. Atributos del envío
        remitente = rng.choice(len(self.rem_participacion), n, p=self.rem_participacion) + 1
        ciudades = self.seeds["ciudades"]
        ciudad = rng.choice(
            len(ciudades), n, p=ciudades["peso_operacion"] / ciudades["peso_operacion"].sum()
        )
        zona = np.empty(n, dtype=np.int64)
        for c in range(len(ciudades)):
            zonas_c = np.flatnonzero(self.zona_ciudad == c)
            sel = ciudad == c
            p = self.zona_peso[zonas_c] / self.zona_peso[zonas_c].sum()
            zona[sel] = zonas_c[rng.choice(len(zonas_c), sel.sum(), p=p)] + 1

        tip_paquete = self.elegir(cfg_e["tip_paquete"], n)
        peso = np.empty(n)
        for t, prm in cfg_e["peso_kg"].items():
            sel = tip_paquete == t
            peso[sel] = rng.lognormal(prm["media_log"], prm["sigma_log"], sel.sum())
        peso = np.clip(peso, 0.05, 999).round(3)

        segmento = self.rem_segmento[remitente - 1]
        valor = np.empty(n)
        for s, prm in cfg_e["vr_declarado_cop"].items():
            sel = segmento == s
            valor[sel] = rng.lognormal(prm["media_log"], prm["sigma_log"], sel.sum())
        valor = np.clip(np.round(valor, -2), 5_000, 50_000_000)

        # 3. Entrega programada: mismo día antes del corte; si no, siguiente día hábil
        corte = (
            int(cfg_h["corte_sla"].split(":")[0]) * SEG_HORA
            + int(cfg_h["corte_sla"].split(":")[1]) * 60
        )
        dia_rec = (inicio_dia(rec) // SEG_DIA).astype("datetime64[D]")
        antes_corte = np.mod(rec, SEG_DIA) < corte
        sig_habil = np.busday_offset(
            dia_rec, 1, roll="backward", weekmask=cfg_h["dias_habiles"], holidays=self.festivos
        )
        dia_prog = (
            np.where(antes_corte, dia_rec, sig_habil).astype("datetime64[s]").astype(np.int64)
        )
        v1, v2 = cfg_h["ventana_programada_mismo_dia"], cfg_h["ventana_programada_dia_siguiente"]
        hora_min_mismo = np.maximum(
            v1["min"], np.ceil(hora_del_dia(rec)) + v1["horas_minimas_desde_recepcion"]
        )
        hora_mismo = rng.integers(
            np.minimum(hora_min_mismo, v1["max"]).astype(np.int64), v1["max"] + 1
        )
        hora_sig = rng.integers(v2["min"], v2["max"] + 1, n)
        programada = dia_prog + np.where(antes_corte, hora_mismo, hora_sig) * SEG_HORA

        # 4. Primer intento: desfase respecto a lo programado
        ret = cfg_e["retraso"]
        sen = self.cfg["senales"]
        dificil = self.zona_dificil[zona - 1]
        hora_pico = np.isin((np.mod(programada, SEG_DIA) // SEG_HORA), cfg_h["horas_pico_trafico"])
        temporada = self.dia_pico[
            np.clip((inicio_dia(programada) - self.ini) // SEG_DIA, 0, len(self.dias) - 1)
        ]
        media = ret["media_horas"] + dificil * sen["zonas_dificiles"]["horas_retraso_extra"]
        desv = ret["desviacion_horas"] * np.where(
            hora_pico, sen["retraso_horas_pico"]["multiplicador"], 1.0
        )
        p_dia = ret["prob_dia_extra"] * np.where(
            dificil, sen["zonas_dificiles"]["multiplicador_zona_dificil"], 1.0
        )
        p_dia = p_dia * np.where(temporada, ret["factor_temporada_pico"], 1.0)
        dias_extra = (rng.random(n) < p_dia) * (1 + rng.poisson(0.5, n))
        t1 = (
            programada
            + (rng.normal(media, desv) * SEG_HORA).astype(np.int64)
            + dias_extra * SEG_DIA
        )
        t1 = np.maximum(t1, rec + 30 * 60)
        t1 = self.ajustar_horario(t1)
        con_intento1 = t1 < self.fin

        self.env = {
            "n": n,
            "rec": rec,
            "remitente": remitente,
            "ciudad": ciudad,
            "zona": zona,
            "tip_paquete": tip_paquete,
            "peso": peso,
            "valor": valor,
            "programada": programada,
            "t1": t1,
            "con_intento1": con_intento1,
            "dificil": dificil,
        }

    # -------------------------------------------------------------- rutas
    def generar_rutas(self) -> None:
        """Crea las rutas (conductor y día) y asigna cada envío a una ruta de su ciudad."""
        e = self.env
        rng = self.rng
        n_ciudades = len(self.seeds["ciudades"])
        n_dias = len(self.dias)
        con = e["con_intento1"]

        dia1 = np.full(e["n"], -1, dtype=np.int64)
        dia1[con] = (inicio_dia(e["t1"][con]) - self.ini) // SEG_DIA
        celda = np.where(con, dia1 * n_ciudades + e["ciudad"], -1)
        conteo = np.bincount(celda[con], minlength=n_dias * n_ciudades)

        # Conductores disponibles por día y ciudad (los retirados dejan de trabajar)
        inicio_dias = self.ini + np.arange(n_dias) * SEG_DIA
        disponibles = np.zeros((n_dias, n_ciudades), dtype=np.int64)
        for c in range(n_ciudades):
            ret = self.cond_retiro[self.cond_ciudad == c]
            disponibles[:, c] = (ret[None, :] > inicio_dias[:, None]).sum(axis=1)
        tope = np.minimum(conteo, (disponibles.ravel() * 0.95).astype(np.int64))

        # Cantidad de rutas por celda ∝ envíos^exponente, con tope y al menos 1 si hay envíos
        objetivo = self.vol["GPS_RUTAS"]
        pesos = conteo.astype(float) ** self.cfg["rutas"]["exponente_rutas"]
        rutas = np.minimum(repartir(objetivo, pesos), tope)
        for _ in range(200):
            deficit = objetivo - rutas.sum()
            holgura = tope - rutas
            if deficit <= 0 or holgura.sum() == 0:
                break
            rutas += np.minimum(repartir(deficit, np.maximum(pesos, 1e-9) * (holgura > 0)), holgura)
        rutas = np.maximum(rutas, (conteo > 0).astype(np.int64))

        # Asignación: conductores al azar entre los disponibles; envíos repartidos entre las rutas
        orden = np.argsort(celda, kind="stable")
        limites = np.searchsorted(celda[orden], np.arange(n_dias * n_ciudades + 1))
        ruta_env = np.full(e["n"], -1, dtype=np.int64)
        cond_env = np.zeros(e["n"], dtype=np.int64)
        ruta_cond, ruta_dia = [], []
        siguiente = 0
        for k in np.flatnonzero(rutas):
            d, c = divmod(k, n_ciudades)
            pool = np.flatnonzero((self.cond_ciudad == c) & (self.cond_retiro > inicio_dias[d]))
            elegidos = rng.choice(pool, rutas[k], replace=False)
            idx = orden[limites[k] : limites[k + 1]]
            local = np.arange(len(idx)) % rutas[k]
            idx = rng.permutation(idx)
            ruta_env[idx] = siguiente + local
            cond_env[idx] = elegidos[local] + 1
            ruta_cond.append(elegidos + 1)
            ruta_dia.append(np.full(rutas[k], d))
            siguiente += rutas[k]

        # Envíos sin intento dentro de la ventana: conductor asignado de su ciudad
        sin = ~con
        for c in range(n_ciudades):
            sel = sin & (e["ciudad"] == c)
            pool = np.flatnonzero((self.cond_ciudad == c) & (self.cond_retiro >= self.fin)) + 1
            cond_env[sel] = rng.choice(pool, sel.sum())

        e["ruta"] = ruta_env
        e["cond"] = cond_env
        self.ruta_cond = np.concatenate(ruta_cond)
        self.ruta_dia = np.concatenate(ruta_dia)

    # ---------------------------------------------------------- resultados
    def resolver_intentos(self) -> None:
        e = self.env
        rng = self.rng
        cfg_e = self.cfg["envios"]
        sen = self.cfg["senales"]
        n = e["n"]
        con = e["con_intento1"]
        hab = self.cond_habilidad[e["cond"] - 1]
        sosp = self.cond_sospechoso[e["cond"] - 1]
        franja = np.isin(
            hora_del_dia(e["t1"]).astype(int), sen["conductores_sospechosos"]["franjas_horas"]
        )
        sosp_franja = sosp & franja

        # Probabilidad de fallo del primer intento, con promedio = prob_fallo_intento1
        f = np.exp(-0.25 * hab) * np.where(e["dificil"], 1.2, 1.0)
        f = f * np.where(sosp_franja, sen["conductores_sospechosos"]["multiplicador_fallo"], 1.0)
        p1 = np.clip(cfg_e["prob_fallo_intento1"] * f / f[con].mean(), 0, 0.9)
        falla1 = con & (rng.random(n) < p1)

        motivos = self.seeds["motivos_fallo"]
        codigos = motivos["motivo_fallo_cod"].to_numpy()
        pesos = np.tile(motivos["peso"].to_numpy(dtype=float), (n, 1))
        pesos[e["dificil"], np.flatnonzero(codigos == "ZONA_DIF")[0]] *= sen["zonas_dificiles"][
            "multiplicador_zona_dificil"
        ]
        pesos[sosp_franja, np.flatnonzero(codigos == "DEST_AUS")[0]] *= sen[
            "conductores_sospechosos"
        ]["multiplicador_fallo"]
        objetivo = motivos["peso"].to_numpy(dtype=float)
        pesos_f1 = self.calibrar(pesos[falla1], objetivo)
        motivo1 = np.full(n, None, dtype=object)
        motivo1[falla1] = codigos[self.categorica_por_fila(pesos_f1)]

        h2 = cfg_e["horas_hasta_intento2"]
        t2 = e["t1"] + rng.integers(h2["min"] * SEG_HORA, h2["max"] * SEG_HORA, n)
        t2 = self.ajustar_horario(t2)
        con_intento2 = falla1 & (t2 < self.fin)
        p2 = np.clip(cfg_e["prob_exito_intento2"] * np.exp(0.15 * hab), 0, 0.95)
        exito2 = con_intento2 & (rng.random(n) < p2)
        falla2 = con_intento2 & ~exito2
        motivo2 = np.full(n, None, dtype=object)
        motivo2[falla2] = codigos[self.categorica_por_fila(self.calibrar(pesos[falla2], objetivo))]

        est = cfg_e["estado_final"]
        estado = np.full(n, est["en_transito"], dtype=object)
        entregado1 = con & ~falla1
        estado[entregado1 | exito2] = est["entregado"]
        estado[falla2] = est["devuelto"]
        entrega = np.full(n, -1, dtype=np.int64)
        entrega[entregado1] = e["t1"][entregado1]
        entrega[exito2] = t2[exito2]

        motivo = np.full(n, None, dtype=object)
        motivo[exito2] = motivo1[exito2]
        motivo[falla2] = motivo2[falla2]
        motivo[falla1 & ~con_intento2] = motivo1[falla1 & ~con_intento2]

        res1 = np.full(n, None, dtype=object)
        res1[con] = np.where(falla1[con], "Fallido", "Exitoso")
        res2 = np.full(n, None, dtype=object)
        res2[con_intento2] = np.where(exito2[con_intento2], "Exitoso", "Fallido")

        ultimo = np.maximum.reduce(
            [e["rec"], np.where(con, e["t1"], 0), np.where(con_intento2, t2, 0)]
        )
        modif = np.minimum(ultimo + rng.integers(60, 30 * 60, n), self.fin - 1)

        e.update(
            t2=t2,
            con_intento2=con_intento2,
            falla1=falla1,
            estado=estado,
            entrega=entrega,
            motivo=motivo,
            res1=res1,
            res2=res2,
            modif=modif,
            hab=hab,
            ultimo=ultimo,
        )
        self.tablas["TMS_ENVIOS"] = pd.DataFrame(
            {
                "id_envio": np.arange(100_000_001, 100_000_001 + n, dtype=np.int64),
                "id_remitente": e["remitente"],
                "cond_id": e["cond"],
                "id_zona_destino": e["zona"],
                "tip_paquete": e["tip_paquete"],
                "peso_kg": e["peso"],
                "rec": e["rec"],
                "fec_entrega_programada": e["programada"],
                "t1": np.where(con, e["t1"], -1),
                "resultado_intento1": res1,
                "t2": np.where(con_intento2, t2, -1),
                "resultado_intento2": res2,
                "fec_entrega_real": entrega,
                "estado_final": estado,
                "motivo_fallo_cod": motivo,
                "vr_declarado": e["valor"],
                "fec_modificacion": modif,
            }
        )

    def metricas_rutas(self) -> None:
        e = self.env
        rng = self.rng
        cfg_r = self.cfg["rutas"]
        nr = len(self.ruta_cond)
        con = e["ruta"] >= 0
        r = e["ruta"][con]
        t1 = e["t1"][con]
        paradas = np.bincount(r, minlength=nr)
        t_min = np.full(nr, np.iinfo(np.int64).max)
        t_max = np.zeros(nr, dtype=np.int64)
        np.minimum.at(t_min, r, t1)
        np.maximum.at(t_max, r, t1)

        # Zona más frecuente de la ruta → distancia de ida y vuelta a la bodega
        par = pd.DataFrame({"r": r, "z": e["zona"][con]}).value_counts().reset_index()
        zona_moda = par.sort_values(["r", "count"], ascending=[True, False]).drop_duplicates("r")
        zona_ruta = np.zeros(nr, dtype=np.int64)
        zona_ruta[zona_moda["r"].to_numpy()] = zona_moda["z"].to_numpy()
        dist = self.tablas["GEO_ZONAS"]["distancia_bodega_km"].to_numpy()[zona_ruta - 1]

        cond = self.ruta_cond - 1
        cat = self.cond_categoria[cond]
        hab = self.cond_habilidad[cond]
        km_parada = pd.Series(cat).map(cfg_r["km_por_parada"]).to_numpy(dtype=float)
        litros_km = pd.Series(cat).map(cfg_r["consumo_litros_por_km"]).to_numpy(dtype=float)
        km = (paradas * km_parada * rng.lognormal(0, 0.15, nr) + 2 * dist).round(2)
        dv = cfg_r["desviacion_ruta"]
        desv_porc = np.maximum(
            rng.normal(dv["media_porc"] - 1.5 * hab, dv["desviacion_porc"]), dv["min_porc"]
        )
        mi, mf = cfg_r["margen_inicio_min"], cfg_r["margen_fin_min"]
        inicio = t_min - rng.integers(mi["min"] * 60, mi["max"] * 60, nr)
        fin = t_max + rng.integers(mf["min"] * 60, mf["max"] * 60, nr)
        plan = paradas + rng.poisson(
            cfg_r["paradas_extra_no_planeadas"]["media"] * np.exp(-0.3 * hab)
        )

        fec_ruta = self.ini + self.ruta_dia * SEG_DIA
        self.tablas["GPS_RUTAS"] = pd.DataFrame(
            {
                "id_ruta": np.arange(1, nr + 1),
                "cond_id": self.ruta_cond,
                "fec_ruta": fec_ruta,
                "hra_inicio": np.mod(inicio, SEG_DIA),
                "hra_fin": np.mod(fin, SEG_DIA),
                "km_recorridos": km,
                "num_paradas_plan": plan,
                "num_paradas_real": paradas,
                "desviacion_ruta_km": (km * desv_porc / 100).round(2),
                "consumo_combustible": (km * litros_km * rng.lognormal(0, 0.1, nr)).round(2),
                "fec_modificacion": np.minimum(
                    fin + rng.integers(5 * 60, 60 * 60, nr), self.fin - 1
                ),
            }
        )

    # ------------------------------------------------------- calificaciones
    def generar_calificaciones(self) -> None:
        e = self.env
        rng = self.rng
        cfg_c = self.cfg["calificaciones"]
        n = self.vol["CAL_DESTINATARIOS"]
        h = cfg_c["horas_despues_entrega"]
        candidatos = np.flatnonzero(
            (e["entrega"] >= 0) & (e["entrega"] < self.fin - h["min"] * SEG_HORA)
        )
        n = min(n, len(candidatos))
        elegidos = np.sort(rng.choice(candidatos, n, replace=False))

        # Puntaje correlacionado con el desempeño, conservando la distribución marginal
        retraso_h = (e["entrega"][elegidos] - e["programada"][elegidos]) / SEG_HORA
        desempeno = (
            -np.clip(retraso_h, -6, 48) / 6 + 0.5 * e["hab"][elegidos] - 0.5 * e["falla1"][elegidos]
        )
        desempeno = (desempeno - desempeno.mean()) / desempeno.std()
        rho = self.cfg["senales"]["calificacion_vs_desempeno"]["correlacion"]
        q = desempeno + rng.normal(0, np.sqrt(1 / rho**2 - 1), n)
        dist = cfg_c["puntaje_1_5"]
        cortes = repartir(n, [dist[k] for k in sorted(dist)])
        puntaje = np.empty(n, dtype=np.int64)
        puntaje[np.argsort(q, kind="stable")] = np.repeat(sorted(dist), cortes)

        fec = np.minimum(
            e["entrega"][elegidos] + rng.integers(h["min"] * SEG_HORA, h["max"] * SEG_HORA, n),
            self.fin - 60,
        )
        comentario = np.empty(n, dtype=object)
        for clave, sel in (
            ("malo", puntaje <= 2),
            ("regular", puntaje == 3),
            ("bueno", puntaje >= 4),
        ):
            opciones = np.array(COMENTARIOS[clave], dtype=object)
            comentario[sel] = opciones[rng.integers(0, len(opciones), sel.sum())]

        orden = np.argsort(fec, kind="stable")
        self.tablas["CAL_DESTINATARIOS"] = pd.DataFrame(
            {
                "id_calificacion": np.arange(1, n + 1),
                "id_envio": self.tablas["TMS_ENVIOS"]["id_envio"].to_numpy()[elegidos][orden],
                "fec_calificacion": fec[orden],
                "puntaje_1_5": puntaje[orden],
                "comentario_texto": comentario[orden],
                "canal_calificacion": self.elegir(cfg_c["canal"], n),
                "fec_modificacion": np.minimum(fec[orden] + rng.integers(0, 600, n), self.fin - 1),
            }
        )

    # ----------------------------------------------------------- novedades
    def generar_novedades(self) -> None:
        e = self.env
        rng = self.rng
        cfg_n = self.cfg["novedades"]
        n = self.vol["DIR_NOVEDADES"]
        cat = self.seeds["tipos_novedad"]
        ids = self.tablas["TMS_ENVIOS"]["id_envio"].to_numpy()

        # Devoluciones: novedad DEV_REM después del último intento
        devueltos = np.flatnonzero(e["estado"] == self.cfg["envios"]["estado_final"]["devuelto"])
        dev = devueltos[rng.random(len(devueltos)) < self.cfg["envios"]["prob_novedad_devolucion"]]
        dev = dev[:n]
        fec_dev = np.minimum(
            e["ultimo"][dev] + rng.integers(2 * SEG_HORA, 24 * SEG_HORA, len(dev)), self.fin - 60
        )

        # Resto: tipos sorteados, más probables en envíos con un intento fallido
        otros_n = n - len(dev)
        peso_env = np.where(e["falla1"], 3.0, 1.0)
        otros = rng.choice(e["n"], otros_n, replace=False, p=peso_env / peso_env.sum())
        sorteables = cat[cat["peso"] > 0]
        tipo_otros = self.elegir(
            dict(zip(sorteables["tip_novedad"], sorteables["peso"], strict=True)), otros_n
        )
        h = cfg_n["horas_despues_recepcion"]
        fec_otros = np.minimum(
            e["rec"][otros] + rng.integers(h["min"] * SEG_HORA, h["max"] * SEG_HORA, otros_n),
            self.fin - 60,
        )

        env = np.concatenate([dev, otros])
        tipo = np.concatenate([np.full(len(dev), "DEV_REM", dtype=object), tipo_otros])
        fec = np.concatenate([fec_dev, fec_otros])
        orden = np.argsort(fec, kind="stable")
        env, tipo, fec = env[orden], tipo[orden], fec[orden]

        desc = np.empty(n, dtype=object)
        for t, textos in DESCRIPCIONES_NOVEDAD.items():
            sel = tipo == t
            desc[sel] = np.array(textos, dtype=object)[rng.integers(0, len(textos), sel.sum())]
        requiere = (
            pd.Series(tipo)
            .map(dict(zip(cat["tip_novedad"], cat["requiere_accion"], strict=True)))
            .to_numpy()
        )

        self.tablas["DIR_NOVEDADES"] = pd.DataFrame(
            {
                "id_novedad": np.arange(1, n + 1),
                "id_envio": ids[env],
                "fec_novedad": fec,
                "tip_novedad": tipo,
                "desc_novedad": desc,
                "id_agente_registro": 1000 + rng.integers(1, cfg_n["agentes_servicio"] + 1, n),
                "requiere_accion": requiere.astype(int),
                "fec_modificacion": np.minimum(fec + rng.integers(0, 600, n), self.fin - 1),
            }
        )

    # ----------------------------------------------------------- anomalías
    def inyectar_anomalias(self) -> None:
        rng = self.rng
        a = self.cfg["anomalias"]
        tms = self.tablas["TMS_ENVIOS"]
        n = len(tms)

        def registrar(clave: str, tabla: str, ids) -> None:
            ids = [int(x) for x in np.atleast_1d(ids)]
            self.anomalias[clave] = {"tabla": tabla, "filas": len(ids), "ids": ids}

        # Conjuntos disjuntos de filas de TMS_ENVIOS para que cada anomalía sea aislable
        orden_azar = rng.permutation(n)
        usado = np.zeros(n, dtype=bool)

        def tomar(k: int, filtro: np.ndarray | None = None) -> np.ndarray:
            ok = ~usado[orden_azar]
            if filtro is not None:
                ok &= filtro[orden_azar]
            sel = orden_azar[ok][: max(1, k)]
            usado[sel] = True
            return sel

        entregado = (tms["fec_entrega_real"] >= 0).to_numpy()
        con_motivo = tms["motivo_fallo_cod"].notna().to_numpy()
        con_t2 = (tms["t2"] >= 0).to_numpy()

        # A3: entrega antes de la recepción
        sel = tomar(int(n * a["A3_entrega_antes_recepcion"]["proporcion"]), entregado)
        tms.loc[sel, "fec_entrega_real"] = tms.loc[sel, "rec"].to_numpy() - rng.integers(
            SEG_HORA, 48 * SEG_HORA, len(sel)
        )
        registrar("A3_entrega_antes_recepcion", "TMS_ENVIOS", tms.loc[sel, "id_envio"])

        # A4: fechas fuera de rango (antes de la fundación o en el futuro)
        sel = tomar(int(n * a["A4_fechas_fuera_rango"]["proporcion"]))
        mitad = len(sel) // 2
        desplaz = np.r_[np.full(mitad, -10 * 365), np.full(len(sel) - mitad, 2 * 365)] * SEG_DIA
        tms.loc[sel, "rec"] = tms.loc[sel, "rec"].to_numpy() + desplaz
        registrar("A4_fechas_fuera_rango_TMS", "TMS_ENVIOS", tms.loc[sel, "id_envio"])

        # A5: huérfanos en TMS_ENVIOS (conductor o zona inexistentes)
        sel = tomar(int(n * a["A5_ids_huerfanos"]["TMS_ENVIOS"]))
        mitad = len(sel) // 2
        tms.loc[sel[:mitad], "cond_id"] = 90_000 + rng.integers(1, 9_999, mitad)
        tms.loc[sel[mitad:], "id_zona_destino"] = 9_000 + rng.integers(1, 999, len(sel) - mitad)
        registrar("A5_huerfanos_TMS", "TMS_ENVIOS", tms.loc[sel, "id_envio"])

        # A6: motivo de fallo sucio y fuera de catálogo
        cfg6 = a["A6_motivo_fallo_sucio"]
        sel = tomar(int(con_motivo.sum() * cfg6["proporcion_sobre_fallidos"]), con_motivo)
        fuera = rng.random(len(sel)) < cfg6["proporcion_fuera_catalogo"]
        sucios = [
            (" " + m.lower() + " ") if rng.random() < 0.5 else m.lower().replace("_", " ")
            for m in tms.loc[sel[~fuera], "motivo_fallo_cod"]
        ]
        tms.loc[sel[~fuera], "motivo_fallo_cod"] = sucios
        tms.loc[sel[fuera], "motivo_fallo_cod"] = np.array(
            ["XX99", "NO_DEF", "FALLA"], dtype=object
        )[rng.integers(0, 3, fuera.sum())]
        registrar("A6_motivo_fallo_sucio", "TMS_ENVIOS", tms.loc[sel, "id_envio"])

        # A10: estado incoherente (Entregado sin fecha; intento 2 sin intento 1)
        k = int(n * a["A10_estado_incoherente"]["proporcion"])
        sel_a = tomar(k // 2, entregado)
        tms.loc[sel_a, "fec_entrega_real"] = -1
        sel_b = tomar(k - k // 2, con_t2)
        tms.loc[sel_b, ["t1"]] = -1
        tms.loc[sel_b, "resultado_intento1"] = None
        registrar("A10_estado_incoherente", "TMS_ENVIOS", tms.loc[np.r_[sel_a, sel_b], "id_envio"])

        # A2: mismo id_envio con valores distintos (reproceso posterior)
        sel = tomar(int(n * a["A2_reproceso_mismo_id"]["proporcion"]))
        repro = tms.loc[sel].copy()
        repro["vr_declarado"] = np.round(
            repro["vr_declarado"] * rng.uniform(0.8, 1.2, len(sel)), -2
        )
        repro["fec_modificacion"] = repro["fec_modificacion"] + rng.integers(
            SEG_HORA, 48 * SEG_HORA, len(sel)
        )
        registrar("A2_reproceso_mismo_id", "TMS_ENVIOS", repro["id_envio"])

        # A1: duplicados exactos de filas limpias
        sel = tomar(int(n * a["A1_duplicados_exactos"]["proporcion"]))
        dup = tms.loc[sel].copy()
        registrar("A1_duplicados_exactos", "TMS_ENVIOS", dup["id_envio"])

        tms = pd.concat([tms, repro, dup], ignore_index=True)
        self.tablas["TMS_ENVIOS"] = tms.sort_values(
            ["id_envio", "fec_modificacion"], kind="stable"
        ).reset_index(drop=True)

        # A4 en GPS_RUTAS
        gps = self.tablas["GPS_RUTAS"]
        perm = rng.permutation(len(gps))
        k4 = max(1, int(len(gps) * a["A4_fechas_fuera_rango"]["proporcion"]))
        sel = perm[:k4]
        mitad = len(sel) // 2
        gps.loc[sel, "fec_ruta"] = (
            gps.loc[sel, "fec_ruta"].to_numpy()
            + np.r_[np.full(mitad, -10 * 365), np.full(len(sel) - mitad, 2 * 365)] * SEG_DIA
        )
        registrar("A4_fechas_fuera_rango_GPS", "GPS_RUTAS", gps.loc[sel, "id_ruta"])

        # A9: ruta inconsistente (fin antes del inicio o km = 0)
        k9 = max(2, int(len(gps) * a["A9_ruta_inconsistente"]["proporcion"]))
        sel = perm[k4 : k4 + k9]
        mitad = len(sel) // 2
        ini_, fin_ = (
            gps.loc[sel[:mitad], "hra_inicio"].to_numpy(),
            gps.loc[sel[:mitad], "hra_fin"].to_numpy(),
        )
        gps.loc[sel[:mitad], "hra_inicio"], gps.loc[sel[:mitad], "hra_fin"] = fin_, ini_
        gps.loc[sel[mitad:], "km_recorridos"] = 0.0
        registrar("A9_ruta_inconsistente", "GPS_RUTAS", gps.loc[sel, "id_ruta"])

        # A7: SLA como texto con unidades
        cli = self.tablas["CLI_REMITENTES"]
        cfg7 = a["A7_sla_como_texto"]
        sel = rng.choice(len(cli), max(1, int(len(cli) * cfg7["proporcion"])), replace=False)
        formatos = cfg7["formatos"]
        cli.loc[sel, "sla_entrega_horas"] = [
            formatos[rng.integers(0, len(formatos))].format(h=h)
            for h in cli.loc[sel, "sla_entrega_horas"]
        ]
        registrar("A7_sla_como_texto", "CLI_REMITENTES", cli.loc[sel, "id_remitente"])

        # CAL_DESTINATARIOS: A5, A8 y A11 en filas disjuntas
        cal = self.tablas["CAL_DESTINATARIOS"]
        perm = rng.permutation(len(cal))
        max_id = int(self.tablas["TMS_ENVIOS"]["id_envio"].max())
        k5 = max(1, int(len(cal) * a["A5_ids_huerfanos"]["CAL_DESTINATARIOS"]))
        sel = perm[:k5]
        cal.loc[sel, "id_envio"] = max_id + rng.integers(1, 1_000_000, len(sel))
        registrar("A5_huerfanos_CAL", "CAL_DESTINATARIOS", cal.loc[sel, "id_calificacion"])

        k8 = max(1, int(len(cal) * a["A8_puntaje_fuera_rango"]["proporcion"]))
        sel = perm[k5 : k5 + k8]
        cal.loc[sel, "puntaje_1_5"] = rng.choice(a["A8_puntaje_fuera_rango"]["valores"], len(sel))
        registrar("A8_puntaje_fuera_rango", "CAL_DESTINATARIOS", cal.loc[sel, "id_calificacion"])

        k11 = max(1, int(len(cal) * a["A11_pii_en_comentarios"]["proporcion"]))
        sel = perm[k5 + k8 : k5 + k8 + k11]
        pii = []
        for _ in range(len(sel)):
            if rng.random() < 0.5:
                t1, t2, t3 = rng.integers(0, 50), rng.integers(100, 1000), rng.integers(1000, 10000)
                pii.append(f"Llámenme al 3{t1:02d} {t2} {t3}")
            else:
                pii.append(f"Escríbanme a {self.fake.user_name()}@{self.fake.free_email_domain()}")
        cal.loc[sel, "comentario_texto"] = [
            p if c is None else f"{c}. {p}"
            for c, p in zip(cal.loc[sel, "comentario_texto"], pii, strict=True)
        ]
        registrar("A11_pii_en_comentarios", "CAL_DESTINATARIOS", cal.loc[sel, "id_calificacion"])

        # A5 en DIR_NOVEDADES
        nov = self.tablas["DIR_NOVEDADES"]
        k = max(1, int(len(nov) * a["A5_ids_huerfanos"]["DIR_NOVEDADES"]))
        sel = rng.choice(len(nov), k, replace=False)
        nov.loc[sel, "id_envio"] = max_id + rng.integers(1, 1_000_000, k)
        registrar("A5_huerfanos_DIR", "DIR_NOVEDADES", nov.loc[sel, "id_novedad"])

    # --------------------------------------------------------------- nulos
    def aplicar_nulos(self) -> None:
        cfg_n = self.cfg["nulos"]
        for tabla, columnas in cfg_n["columnas"].items():
            df = self.tablas[tabla]
            for col in columnas:
                sel = self.rng.random(len(df)) < cfg_n["proporcion"]
                df[col] = df[col].astype(object)
                df.loc[sel, col] = None

    # -------------------------------------------------------------- salida
    def preparar_salida(self) -> None:
        """Convierte los segundos internos a los tipos de fecha y hora de la fuente."""

        def ts(col: pd.Series) -> pd.Series:
            v = col.to_numpy(dtype=np.int64)
            return pd.Series(
                np.where(v >= 0, v, np.iinfo(np.int64).min).astype("datetime64[s]"), index=col.index
            )

        def fecha(col: pd.Series) -> pd.Series:
            return ts(col).dt.normalize().dt.date.where(col >= 0, None)

        def hora(col: pd.Series) -> pd.Series:
            delta = pd.Series(
                pd.to_timedelta(np.mod(col.to_numpy(dtype=np.int64), SEG_DIA), unit="s"),
                index=col.index,
            )
            return delta.where(col >= 0, pd.NaT)

        for t in DIMENSIONES + HECHOS:
            self.tablas[t]["fec_modificacion"] = ts(self.tablas[t]["fec_modificacion"])
        self.tablas["OPE_CONDUCTORES"]["fec_ingreso"] = fecha(
            self.tablas["OPE_CONDUCTORES"]["fec_ingreso"]
        )

        tms = self.tablas["TMS_ENVIOS"]
        salida = pd.DataFrame(
            {
                "id_envio": tms["id_envio"],
                "id_remitente": tms["id_remitente"],
                "cond_id": tms["cond_id"],
                "id_zona_destino": tms["id_zona_destino"],
                "tip_paquete": tms["tip_paquete"],
                "peso_kg": tms["peso_kg"],
                "fec_recepcion": fecha(tms["rec"]),
                "hra_recepcion": hora(tms["rec"]),
                "fec_entrega_programada": ts(tms["fec_entrega_programada"]),
                "fec_intento1": fecha(tms["t1"]),
                "hra_intento1": hora(tms["t1"]),
                "resultado_intento1": tms["resultado_intento1"],
                "fec_intento2": fecha(tms["t2"]),
                "hra_intento2": hora(tms["t2"]),
                "resultado_intento2": tms["resultado_intento2"],
                "fec_entrega_real": ts(tms["fec_entrega_real"]).where(tms["fec_entrega_real"] >= 0),
                "estado_final": tms["estado_final"],
                "motivo_fallo_cod": tms["motivo_fallo_cod"],
                "vr_declarado": tms["vr_declarado"],
                "fec_modificacion": tms["fec_modificacion"],
            }
        )
        self.tablas["TMS_ENVIOS"] = salida

        gps = self.tablas["GPS_RUTAS"]
        gps["fec_ruta"] = fecha(gps["fec_ruta"])
        gps["hra_inicio"] = hora(gps["hra_inicio"])
        gps["hra_fin"] = hora(gps["hra_fin"])
        for t, col in (("CAL_DESTINATARIOS", "fec_calificacion"), ("DIR_NOVEDADES", "fec_novedad")):
            self.tablas[t][col] = ts(self.tablas[t][col])

    def escribir(self, directorio: Path) -> dict:
        directorio.mkdir(parents=True, exist_ok=True)
        formatos = self.cfg["salida"]["formatos"]
        resumen = {}
        for tabla, df in self.tablas.items():
            fmt = formatos[tabla]
            ruta = directorio / f"{tabla}.{fmt}"
            if fmt == "parquet":
                tipos = {c: pa.time32("s") for c in df.columns if c.startswith("hra_")}
                datos = df.copy()
                for c in tipos:
                    datos[c] = [
                        None if pd.isna(v) else (pd.Timestamp(0) + v).time() for v in datos[c]
                    ]
                pq.write_table(pa.Table.from_pandas(datos, preserve_index=False), ruta)
            else:
                texto = df.copy()
                for c in texto.columns:
                    if pd.api.types.is_datetime64_any_dtype(texto[c]):
                        texto[c] = (
                            texto[c].dt.strftime("%Y-%m-%d %H:%M:%S").where(texto[c].notna(), None)
                        )
                    elif pd.api.types.is_timedelta64_dtype(texto[c]):
                        texto[c] = formatear_hora(texto[c])
                    elif c in COLUMNAS_FECHA:
                        texto[c] = texto[c].map(
                            lambda d: None if d is None or pd.isna(d) else d.isoformat()
                        )
                if fmt == "csv":
                    texto.to_csv(ruta, index=False, encoding="utf-8", lineterminator="\n")
                else:
                    texto.to_json(ruta, orient="records", lines=True, force_ascii=False)
            resumen[tabla] = {"archivo": ruta.name, "formato": fmt, "filas": len(df)}
            LOG.info("%-18s %9d filas -> %s", tabla, len(df), ruta.name)
        return resumen

    # ---------------------------------------------------------------- flujo
    def ejecutar(self, directorio: Path) -> dict:
        pasos = (
            self.generar_zonas,
            self.generar_remitentes,
            self.generar_conductores,
            self.generar_envios,
            self.generar_rutas,
            self.resolver_intentos,
            self.metricas_rutas,
            self.generar_calificaciones,
            self.generar_novedades,
            self.aplicar_nulos,
            self.inyectar_anomalias,
            self.preparar_salida,
        )
        for paso in pasos:
            t0 = time.perf_counter()
            paso()
            LOG.info("%-24s %6.1f s", paso.__name__, time.perf_counter() - t0)
        resumen = self.escribir(directorio)
        manifiesto = {
            "semilla": self.cfg["semilla"],
            "ventana": [str(self.cfg["fechas"]["inicio"]), str(self.cfg["fechas"]["fin"])],
            "tablas": resumen,
            "anomalias": self.anomalias,
        }
        with open(directorio / "_manifiesto.json", "w", encoding="utf-8") as f:
            json.dump(manifiesto, f, ensure_ascii=False, indent=1)
        return manifiesto


def main() -> None:
    parser = argparse.ArgumentParser(description="Genera los datos sintéticos de LogiTrack.")
    parser.add_argument("--config", type=Path, default=DIR_BASE / "config.yaml")
    parser.add_argument(
        "--salida",
        type=Path,
        default=None,
        help="Directorio de salida (por defecto, el de config.yaml)",
    )
    parser.add_argument(
        "--escala", type=float, default=1.0, help="Factor sobre el volumen de las tablas de hechos"
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S"
    )
    cfg = cargar_config(args.config)
    seeds = cargar_seeds(args.config.parent / "seeds")
    salida = args.salida or (args.config.parent / cfg["salida"]["directorio"])
    t0 = time.perf_counter()
    Generador(cfg, seeds, escala=args.escala).ejecutar(salida)
    LOG.info("Generación completa en %.1f s -> %s", time.perf_counter() - t0, salida)


if __name__ == "__main__":
    main()
