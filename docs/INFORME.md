# Informe — Laboratorio Apache Airflow: pipeline Medallion del corpus EMCALI

**Curso:** Gestión de Proyectos de IA
**Autores:** Jacobo Unzueta (jacobo.unzueta@uao.edu.co) y Rommel Prieto (rommel.prieto@uao.edu.co)
**Fecha:** 26 de noviembre de 2026
**Guía base:** *Apache Airflow en Windows con WSL2 y Docker* (Juan Manuel Núñez Velasco)

Implementación del laboratorio de Airflow usando como dominio el corpus real de EMCALI.
El DAG reproduce las capas **Bronze → Silver → Gold** desde el HTML ya capturado, sin
volver a la web, y carga el resultado en un **Data Warehouse PostgreSQL**.

---

## 1. Arquitectura desplegada

| Servicio | Imagen | Rol | Puerto |
|---|---|---|---|
| `airflow-apiserver` | `airflow-emcali:3.3.2` | API + UI | 8080 |
| `airflow-scheduler` | `airflow-emcali:3.3.2` | Programa las tareas | interno |
| `airflow-dag-processor` | `airflow-emcali:3.3.2` | Parsea los DAGs | interno |
| `airflow-worker` | `airflow-emcali:3.3.2` | Ejecuta tareas (Celery) | interno |
| `airflow-triggerer` | `airflow-emcali:3.3.2` | Tareas diferidas | interno |
| `airflow-init` | `airflow-emcali:3.3.2` | Migraciones + admin (one-shot) | — |
| `postgres` | `postgres:16` | Metadata de Airflow | interno |
| `redis` | `redis:7.2-bookworm` | Broker de Celery | interno |
| `warehouse` | `postgres:16` | Data Warehouse EMCALI | 5433 |

Versiones verificadas: **Airflow 3.3.2**, Python 3.13.15, BeautifulSoup 4.15.0,
lxml 6.1.3, psycopg 3.3.5, Docker 29.9.2, Compose v5.6.1.

```text
Airflow (CeleryExecutor)
  api-server ── scheduler ── dag-processor
       │             │
       │        redis (broker)
       │             │
       └──── worker ─┴── triggerer
                 │
        ┌────────┴─────────┐
        │                  │
   postgres            warehouse
   (metadata)          (emcali.*)
```

La separación de bases es deliberada: la metadata de Airflow no se mezcla con el
warehouse analítico, y este último puede reiniciarse sin afectar la orquestación.

---

## 2. Capas del corpus

El corpus original tiene las tres capas en disco, aunque solo Gold se versiona en Git:

| Capa | Origen | Contenido | Archivos |
|---|---|---|---|
| Bronze | `data/raw/` | HTML del wrapper + `.render.html` de iframes | 722 HTML (478 wrappers + 166 renders + 78 huérfanos) |
| Silver | `data/processed/` | Markdown limpio | 478 `.md` |
| Gold | `data/gold/` | Markdown + front matter + `corpus.jsonl` | 478 `.md` |

El manifiesto del laboratorio resume los 478 documentos (título, sección, URL, render,
palabras, SHA-256) y es la entrada del DAG. Se generó con
`scripts/importar_corpus.py`, que **solo lee** el repositorio original.

| Conjunto | Documentos | Renders | Tamaño Bronze |
|---|---|---|---|
| Muestra versionada (`data/`) | 30 | 22 | 4.31 MB |
| Corpus completo (`data_full/`) | 478 | 166 | 47.94 MB |

Los 78 HTML huérfanos del origen son banners y páginas descartadas por contenido
insuficiente; no están en Gold y no se copiaron al laboratorio. Si se apuntara el DAG
directamente al bronze original, `validar_bronze` los reportaría como sobrantes.

---

## 3. DAG y tareas

`emcali_medallion_etl` usa TaskFlow (`@task`), `schedule=None`, `catchup=False` y
`retries=1`.

| Tarea | Qué hace | Duración (478 docs) |
|---|---|---|
| `validar_bronze` | Verifica wrapper y render de cada documento, cobertura y HTML sobrantes | 0.148 s |
| `transformar_a_silver` | HTML → Markdown con BeautifulSoup/lxml; compara SHA-256 con el original | 7.051 s |
| `integrar_a_gold` | Front matter + escritura Gold + reconstrucción de `corpus.jsonl` | 0.211 s |
| `verificar_calidad` | Vacíos, palabras mínimas, duplicados y consistencia de conteos | 0.181 s |
| `cargar_datawarehouse` | Carga idempotente en `emcali.*` y auditoría en `load_runs` | 0.223 s |

![DAG con las cinco tareas](../evidencias/capturas/04_airflow_dag.png)

La única tarea intensiva es la extracción: recorre 478 HTML, elige el render cuando hay
iframe y regenera el Markdown. El resto son validaciones y una carga masiva pequeña.

---

## 4. Ejecución

Se ejecutó primero la muestra de 30 documentos y después el corpus completo:

| Ejecución | Documentos | Duración | Estado |
|---|---|---|---|
| Muestra | 30 | 7.09 s | Éxito |
| Corpus completo | 478 | **12.32 s** | Éxito |

![Historial de ejecuciones](../evidencias/capturas/05_airflow_runs.png)

Resultado de la tarea de extracción para el corpus completo:

```json
{"documentos": 478, "palabras": 167072,
 "coincidencias_sha256": 478, "discrepancias_sha256": 0}
```

**478/478 documentos regenerados byte a byte** (SHA-256) desde Bronze. La reproducibilidad
es total: el HTML es la fuente de verdad y el extractor actual reconstruye exactamente el
Silver que ya existía.

![Log de transformar_a_silver](../evidencias/capturas/07_airflow_task_silver.png)

---

## 5. Data Warehouse

Esquema creado en el servicio `warehouse`:

- `emcali.sections(section)` — 24 secciones.
- `emcali.documents(section, slug, title, source_url, canonical_url, description,
  render, language, word_count, content_sha256, body, captured_at, loaded_at)`.
- `emcali.load_runs(load_id, dag_run_id, started_at, finished_at, documentos,
  palabras, estado)`.

Resultado de la carga completa:

```sql
SELECT count(*), count(DISTINCT section), sum(word_count) FROM emcali.documents;
-- 478 | 24 | 167072
```

| Sección | Documentos | Palabras |
|---|---|---|
| noticias | 310 | 110 971 |
| transparencia | 70 | 19 537 |
| atencion-y-servicio-a-la-ciudadania | 21 | 6 306 |
| energia | 20 | 5 746 |
| acueducto | 18 | 7 994 |
| telco | 17 | 3 554 |
| sostenibilidad | 5 | 2 431 |
| otras 17 secciones | 17 | 10 533 |

La carga hace `TRUNCATE` de `documents` y reinserción completa, de modo que el warehouse
siempre refleja el manifiesto activo. `load_runs` deja la auditoría:

```text
load_id | documentos | palabras | estado
   3    |    478     | 167072   | ok     (corpus completo)
   1    |     30     |  23340   | ok     (muestra)
```

---

## 6. Calidad de datos

| Comprobación | Resultado |
|---|---|
| Documentos vacíos | 0 |
| Documentos con menos de 15 palabras | 0 (mínimo: 16) |
| Silver / Gold / índice vs manifiesto | 478 / 478 / 478 |
| Duplicados por `content_sha256` | 4 grupos |

Los cuatro grupos son **alias legítimos** del mismo contenido publicado en dos rutas:

- `acueducto/acueducto` = `acueducto/acueducto-y-alcantarillado`
- `inicio/inicio` = `portada/inicio`
- `notificaciones-actos-administrativos` duplicado en dos secciones
- `informacion-sobre-decisiones...` duplicado en dos secciones

La tarea los reporta pero no falla: son parte del corpus real y deben deduplicarse en la
capa de consumo (por ejemplo, con una vista `DISTINCT ON (content_sha256)`), no
eliminarse del linaje.

---

## 7. Evidencias

| Evidencia | Archivo |
|---|---|
| Interfaz de Airflow (login) | `evidencias/capturas/01_airflow_login.png` |
| Lista de DAGs | `evidencias/capturas/03_airflow_dags.png` |
| DAG y grid de tareas | `evidencias/capturas/04_airflow_dag.png` |
| Historial de ejecuciones | `evidencias/capturas/05_airflow_runs.png` |
| Detalle de la ejecución | `evidencias/capturas/06_airflow_run.png` |
| Log de extracción | `evidencias/capturas/07_airflow_task_silver.png` |
| Log de carga al warehouse | `evidencias/capturas/08_airflow_task_warehouse.png` |
| Ejecuciones y tareas | `evidencias/ejecuciones.txt` |
| Logs clave de las tareas | `evidencias/logs_tareas.txt` |
| Esquema y consultas del warehouse | `evidencias/warehouse.txt` |
| Versiones y digests | `evidencias/versiones.txt`, `evidencias/imagenes.txt` |
| Manifiestos | `evidencias/manifiestos.txt` |

---

## 8. Conclusiones

1. **El Medallion real funciona.** Airflow no sustituye el ETL: lo orquesta. Las 478
   páginas se regeneran desde Bronze y el resultado coincide al 100 % con el Silver/Gold
   existente.
2. **Airflow aporta control, no magia.** El valor está en la validación previa, el orden,
   los logs por tarea, los reintentos y el historial; la lógica sigue viviendo en Python.
3. **El coste está en la extracción.** El 57 % del tiempo (7.05 s de 12.32 s) se va en
   HTML → Markdown; Gold, calidad y carga suman menos de 0.7 s.
4. **Separar metadata y warehouse simplifica el ciclo de vida.** Reiniciar el warehouse
   no afecta a Airflow, y `load_runs` deja trazabilidad de cada carga.
5. **La muestra versionada hace reproducible el laboratorio.** El repo se clona y ejecuta
   con 30 documentos; el corpus completo se importa en local sin subir 48 MB de HTML.
6. **Los duplicados son un hallazgo, no un fallo.** El mismo contenido publicado en dos
   rutas debe resolverse en consumo, no borrando linaje.

### Limitaciones y siguientes pasos

- El DAG es manual (`schedule=None`); pasar a `@daily` es un cambio de una línea.
- La carga es *full refresh*; un modo incremental por `content_sha256` sería el siguiente
  paso natural.
- No hay tests unitarios del extractor dentro del repo; se apoya en la comparación de
  SHA-256 contra el corpus original.
- Se puede añadir un `DockerOperator`/`KubernetesPodOperator` si la extracción crece.

---

## 9. Reproducibilidad

```bash
cd ~/proyectos/airflow-emcali
cp .env.example .env
make build
make init
make up

# Muestra de 30 documentos
make trigger

# Corpus completo (478)
make full
make trigger

# Verificación
make dw
```

El DAG se puede disparar también desde la UI (`http://localhost:8080`, `airflow` /
`airflow`) con el botón **Trigger**.
