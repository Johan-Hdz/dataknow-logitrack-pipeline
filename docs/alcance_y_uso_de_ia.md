# Alcance de la entrega y uso de IA

## Alcance

- Se entregan las **Fases 1 a 4**.
- **La Fase 5 (gobierno, seguridad y calidad) no se implementó.** No conozco los procesos que conlleva (roles y accesos diferenciados, catálogo de datos, auditoría, demostración de acceso denegado) y prefiero decirlo con honestidad antes que entregar algo que no puedo explicar.
- Algunos requisitos de la Fase 5 ya quedaron cubiertos por las fases anteriores:

| Requisito de la Fase 5 | Dónde está |
| --- | --- |
| Ninguna credencial en el código; secretos en el gestor de la plataforma | Key Vault (Fase 2); `.gitignore` y gitleaks (todas las fases) |
| Hash o enmascaramiento de PII desde Silver | HMAC-SHA256 en Silver (Fase 3) |
| Un componente, una identidad, mínimo privilegio | Identidad administrada de Data Factory y roles por contenedor (Fases 2 y 4) |
| Alerta de fallo y reporte diario | Fase 4 |
| Alerta de anomalía de volumen (±30 % contra las últimas 7 ejecuciones) | Fase 4 (`validar_volumen`) |
| Linaje de tres campos calculados de Gold | [`pipelines/gold/README.md`](../pipelines/gold/README.md) |
| CHANGELOG | [`CHANGELOG.md`](../CHANGELOG.md) |

- **No cubierto:** los tres roles humanos con evidencia de acceso denegado, el catálogo de datos de Silver y Gold, y la demostración de la auditoría de accesos.

## Qué sabía y en qué me ayudó la IA

Usé IA (Claude) para escribir código y scripts, además de explicarme las herramientas. Yo ejecuté cada paso en mi equipo y en mi suscripción de Azure, tomé las decisiones de plataforma y documenté las desviaciones (por ejemplo, descartar Fabric por el tenant institucional y cambiar de región tras verificar la cuota).

| Área | Antes de la prueba | Con ayuda de la IA |
| --- | --- | --- |
| SQL Server y modelo relacional | Lo conocía | DDL, diccionario y diagrama ER, revisados por mí |
| Git, ramas y GitHub | Lo conocía | Convenciones de commits, CI de GitHub Actions |
| Análisis de requisitos y documentación | Lo conocía (servicio social, Scrum) | Estructura del README, supuestos y reglas de negocio |
| Python para generar y cargar datos | Lo estoy aprendiendo | Escribió la mayor parte de `generate.py` y `load.py` |
| Terraform (IaC) | Nuevo para mí | Escribió el código; yo desplegué y resolví los errores de la suscripción |
| Azure: Data Lake, Key Vault, Data Factory, Log Analytics | Nuevo para mí | Diseño, código y capturas paso a paso |
| Databricks, PySpark, Delta y Unity Catalog | Nuevo para mí | Escribió los notebooks; yo los ejecuté y validé los conteos |
| Arquitectura Medallion y calidad de datos | Conocía el concepto | Reglas de Silver y Gold, pruebas de calidad |
| Orquestación, reintentos y alertas (KQL) | Nuevo para mí | Diseño del DAG, alertas y tablero |
| Seguridad (secretos, PII, mínimo privilegio) | Conocimiento básico | Implementación con Key Vault, HMAC y roles |

Mi perfil es de desarrollador .NET; esta es mi primera experiencia con ingeniería de datos y con Azure. Mi interés es orientar mi carrera al desarrollo e implementación de IA.
