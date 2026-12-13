# Changelog

Todos los cambios relevantes del proyecto se registran en este archivo.

El formato sigue [Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/) y el proyecto usa [Versionado Semántico](https://semver.org/lang/es/). Cada entrada indica fecha, autor y descripción.

## [Unreleased]

## [0.1.0] - 2026-12-13

Autor: Joahan Hernández Granados

### Added

- Estructura inicial del repositorio: `data-generation/`, `docs/`, `infra/`, `orchestration/`, `pipelines/`, `sql/`, `tests/` y `.github/workflows/`.
- README con la declaración del sector (Escenario D — LogiTrack), la plataforma (Microsoft Azure, `southcentralus`) y la justificación de ambas.
- Archivos base de calidad y seguridad: `.gitignore`, `.gitattributes`, `.editorconfig`, `.env.example`, `pyproject.toml` (Ruff y pytest) y `.pre-commit-config.yaml` (Ruff, gitleaks y validaciones básicas).
- Dependencias de Python en `requirements.txt` y `requirements-dev.txt`.
