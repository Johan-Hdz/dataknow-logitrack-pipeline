# Pruebas de calidad de datos

Notebook `pruebas_calidad.py`, desplegado en `/Shared/dataknow/calidad/pruebas_calidad`. Validaciones propias en PySpark (el enunciado las acepta) para no agregar dependencias a un clúster de nodo único. Guarda cada ejecución en `operaciones.pruebas_calidad` y termina con error si alguna falla. Una prueba que no se puede ejecutar queda como `ERROR` sin detener las demás.

| Prueba | Capa | Verificación | Umbral |
| --- | --- | --- | --- |
| Q1 | Silver | `id_envio` único en `tms_envios` | 0 repetidos |
| Q2 | Gold | Huérfanos de `cond_id`, `id_remitente` e `id_zona_destino` en `fact_envios` | 0 |
| Q3 | Silver | `fec_entrega_real` ≥ `ts_recepcion` | 0 violaciones |
| Q4 | Silver | `puntaje_1_5` dentro de 1 a 5 | 0 fuera de rango |
| Q5 | Silver | `Entregado` implica fecha de entrega y al menos un intento | 0 |
| Q6a | Silver | Nulos en columnas críticas de `tms_envios` | 0 |
| Q6b | Silver | % máximo de nulos en columnas no críticas | ≤ 8 % |
| Q7 | Gold | `score_desempeno` entre 0 y 1; pesos que suman 1,00 | 0 fuera de rango |
| Q8 | Gold | Filas de `fact_envios` = envíos válidos de Silver | Diferencia 0 |
| Q9 | Silver y Gold | Ninguna columna de PII directa (nombres, documento original, agente) | 0 |
