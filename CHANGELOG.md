# Changelog

Todos los cambios relevantes del proyecto se registran en este archivo.

El formato sigue [Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/) y el proyecto usa [Versionado Semántico](https://semver.org/lang/es/). Cada entrada indica fecha, autor y descripción.

## [Unreleased]

Autor: Joahan Hernández Granados

### Added

- 2026-12-13: DDL de la base fuente `logitrack_source` (`sql/01_create_database.sql` y `sql/02_create_tables.sql`) con las 7 tablas del Escenario D y la columna técnica `fec_modificacion`.
- 2026-12-13: Diccionario de datos de la fuente en `docs/diccionario_fuente.md`.
- 2026-12-13: Diagrama entidad-relación de la base fuente en `docs/diagrama_er.md`, con fuente Mermaid (`docs/diagrama_er.mmd`) e imagen PNG.
- 2026-12-13: `data-generation/config.yaml` con semilla, fechas, volúmenes, distribuciones, nulos, anomalías y formatos de salida.
- 2026-12-13: Catálogos de referencia en `data-generation/seeds/` (ciudades, motivos de fallo, tipos de vehículo, segmentos de cliente y tipos de novedad).
- 2026-12-13: Dependencia `holidays` para calcular el siguiente día hábil con festivos de Colombia.
- 2026-12-13: Generador `data-generation/generate.py`: 7 tablas con semilla fija, estacionalidad, señales ocultas, nulos controlados, 11 anomalías (A1 a A11), salida en CSV, JSON Lines y Parquet, y manifiesto de anomalías.
- 2026-12-13: Pruebas `tests/test_generate.py` (reproducibilidad, formatos, volúmenes, integridad referencial, nulos, anomalías y tasa de fallo).
- 2026-12-13: Script de carga `data-generation/load.py`: lee CSV, JSON Lines y Parquet por lotes, toma el esquema de `INFORMATION_SCHEMA`, valida tipos y longitudes, y carga con `fast_executemany` en una transacción por tabla (idempotente).
- 2026-12-13: Pruebas `tests/test_load.py` que validan sin SQL Server que cada archivo cabe en el DDL; fixtures compartidas en `tests/conftest.py`.

### Changed

- 2026-12-13: `config.yaml`: ventana de hora programada, desfase del primer intento, días hábiles, horas de ruta derivadas de los intentos y `prob_novedad_devolucion` de 0,80 a 0,30 para que las devoluciones quepan en las 150 000 novedades.

## [0.1.0] - 2026-12-13

Autor: Joahan Hernández Granados

### Added

- Estructura inicial del repositorio: `data-generation/`, `docs/`, `infra/`, `orchestration/`, `pipelines/`, `sql/`, `tests/` y `.github/workflows/`.
- README con la declaración del sector (Escenario D — LogiTrack), la plataforma (Microsoft Azure, `southcentralus`) y la justificación de ambas.
- Archivos base de calidad y seguridad: `.gitignore`, `.gitattributes`, `.editorconfig`, `.env.example`, `pyproject.toml` (Ruff y pytest) y `.pre-commit-config.yaml` (Ruff, gitleaks y validaciones básicas).
- Dependencias de Python en `requirements.txt` y `requirements-dev.txt`.
