# Laboratorio Airflow — Pipeline Medallion del corpus EMCALI

Orquestación con **Apache Airflow 3.3.2** del pipeline ETL del corpus de EMCALI,
usando las tres capas Medallion reales:

```
Bronze (HTML crudo)  ->  Silver (Markdown limpio)  ->  Gold (MD + índice)  ->  PostgreSQL
```

El DAG **no vuelve a la web**: reprocesa el HTML ya capturado y regenera Silver y
Gold de forma determinista. Después carga el resultado en un Data Warehouse
PostgreSQL separado de la metadata de Airflow.

## Arquitectura

```
Windows 11 + Docker Desktop (WSL2)
┌──────────────────────────────────────────────────────────────────────┐
│                                                                      │
│  Airflow (CeleryExecutor)                                            │
│  ┌──────────────┐  ┌───────────┐  ┌──────────────┐  ┌────────────┐   │
│  │ api-server   │  │ scheduler │  │ dag-processor│  │ worker     │   │
│  │ :8080        │  │           │  │              │  │            │   │
│  └──────────────┘  └─────┬─────┘  └──────────────┘  └─────┬──────┘   │
│                          │                               │          │
│                   ┌──────▼──────┐                 ┌──────▼───────┐   │
│                   │ postgres    │                 │  warehouse   │   │
│                   │ (metadata)  │                 │  :5433       │   │
│                   └─────────────┘                 └──────────────┘   │
│                                                                      │
│  Volúmenes: data/bronze -> data/silver -> data/gold -> emcali.*      │
└──────────────────────────────────────────────────────────────────────┘
```

## Capas del corpus

| Capa | Carpeta local | Contenido | Documentos |
|---|---|---|---|
| Bronze | `data/raw` (origen) → `data*/bronze` | HTML del wrapper + `.render.html` de iframes | 478 + 166 renders |
| Silver | `data/processed` (origen) → `data*/silver` | Markdown limpio sin metadatos | 478 |
| Gold | `data/gold` (origen) → `data*/gold` | Markdown con front matter + `corpus.jsonl` | 478 |

En el laboratorio, `data/bronze` contiene la **muestra de 30 documentos** que se
versiona; `data_full/bronze` contiene los **478 documentos** (ignorado por git).
Ambos se generan con `scripts/importar_corpus.py` desde el repo `emcali-corpus`.

## DAG `emcali_medallion_etl`

| Tarea | Qué hace |
|---|---|
| `validar_bronze` | Lee `manifest.json`, verifica wrapper y render de cada documento, reporta HTML huérfanos y cobertura |
| `transformar_a_silver` | HTML → Markdown con el extractor del corpus; compara SHA-256 con el original |
| `integrar_a_gold` | Añade front matter, escribe Gold y reconstruye `corpus.jsonl` |
| `verificar_calidad` | Documentos vacíos, menos de 15 palabras, duplicados y consistencia de conteos |
| `cargar_datawarehouse` | Carga idempotente en `emcali.sections`, `emcali.documents` y `emcali.load_runs` |

## Puesta en marcha

Requisitos: WSL2 + Docker Desktop, 4 GB de RAM para Airflow (recomendado 8 GB),
~4 GB de disco para imágenes.

```bash
cd ~/proyectos/airflow-emcali
cp .env.example .env          # AIRFLOW_UID=1000 para WSL

make build
make init                     # migraciones + usuario admin
make up                       # Airflow + warehouse

# Muestra de 30 documentos (por defecto, ya incluida en data/)
make trigger

# Corpus completo de 478 documentos
# (CORPUS_DIR debe apuntar a la carpeta data/ del repo emcali-corpus)
make full CORPUS_DIR=/ruta/a/emcali-corpus/data
make trigger
```

Servicios:

| Servicio | URL / acceso |
|---|---|
| Airflow UI | http://localhost:8080 (`airflow` / `airflow`) |
| PostgreSQL warehouse | `localhost:5433` (`emcali` / `emcali`) |
| Metadata DB de Airflow | interno (`postgres:5432`) |
| Flower (opcional) | `docker compose --profile flower up -d flower` → http://localhost:5555 |

Comandos útiles:

```bash
make ps            # estado de contenedores
make logs          # logs del scheduler
make run           # despausa y dispara el DAG
make dw            # resumen del warehouse
make warehouse     # psql interactivo
make down          # detener (conserva volúmenes)
make clean         # down -v (ELIMINA metadata y warehouse)
```

## Resultados de la ejecución

| Indicador | Valor |
|---|---|
| Documentos procesados | 478 (166 con iframe renderizado) |
| Palabras | 167 072 |
| Duración total del DAG | 12.32 s |
| Extracción HTML → Markdown | 7.05 s |
| Coincidencias SHA-256 con el corpus original | **478/478 (100 %)** |
| Documentos vacíos / con menos de 15 palabras | 0 / 0 |
| Duplicados por contenido | 4 grupos (alias legítimos) |
| Filas en el warehouse | 478 en 24 secciones |

![Ejecuciones del DAG](evidencias/capturas/05_airflow_runs.png)

La muestra de 30 documentos se ejecuta en 7.09 s y también reproduce el 100 % de los
hashes. El detalle completo está en `docs/INFORME.md`.

## Data Warehouse

```sql
-- documentos por sección
SELECT section, count(*), sum(word_count)
FROM emcali.documents
GROUP BY section
ORDER BY count(*) DESC;

-- última carga
SELECT load_id, dag_run_id, documentos, palabras, started_at, finished_at
FROM emcali.load_runs
ORDER BY load_id DESC
LIMIT 1;
```

Esquema:

- `emcali.sections(section)` — catálogo de secciones.
- `emcali.documents(section, slug, title, source_url, canonical_url, description,
  render, language, word_count, content_sha256, body, captured_at, loaded_at)`.
- `emcali.load_runs(load_id, dag_run_id, started_at, finished_at, documentos,
  palabras, estado)`.

La carga hace `TRUNCATE` de `documents` y vuelve a insertar, por lo que refleja
siempre el manifiesto activo (muestra o corpus completo).

## Muestra vs. corpus completo

- `data/` (versionado): 30 documentos, 24 secciones, ~4 MB de bronze. Sirve para
  clonar el repo y ejecutar el DAG sin depender del corpus original.
- `data_full/` (local, ignorado): 478 documentos y 166 renders, ~54 MB.
- El DAG lee `EMCALI_DATA_DIR` (por defecto `/opt/airflow/emcali/data`). `make full`
  recrea los contenedores con `/opt/airflow/emcali/data_full`.
- La importación usa `--origen` (o `CORPUS_DIR`). Por defecto espera el repo como
  hermano (`../emcali-corpus/data`); si no, indica la ruta:
  `make full CORPUS_DIR=/ruta/a/emcali-corpus/data`.

## Relación con la guía del profesor

La guía usa dos CSV de estudiantes. Aquí se mantiene la misma estructura de cuatro
pasos y se sustituye el dominio por un corpus real:

| Guía | Este laboratorio |
|---|---|
| `validar_bronze` | Valida 478 HTML + renders contra un manifiesto |
| `transformar_a_silver` | Extrae Markdown con BeautifulSoup/lxml (sin red) |
| `integrar_a_gold` | Front matter + índice JSONL + SHA-256 |
| `cargar_datawarehouse` | PostgreSQL con esquema `emcali` y auditoría de cargas |

## Solución de problemas

| Problema | Comprobación |
|---|---|
| `AIRFLOW_UID` warning / permisos | `.env` con `AIRFLOW_UID=1000` (`id -u` en WSL) |
| El DAG no aparece | `docker compose exec airflow-scheduler airflow dags list-import-errors` |
| Faltan módulos (`bs4`, `lxml`, `psycopg`) | `make build` después de cambiar `requirements-airflow.txt` |
| `No existe manifest.json` | `python3 scripts/importar_corpus.py --modo sample` |
| Warehouse sin filas | Revisa los logs de `cargar_datawarehouse` y `make dw` |
| El DAG usa la muestra y quieres el completo | `make full` (recrea contenedores con `data_full`) |
| Puerto 8080 ocupado | Cambia el mapeo en `docker-compose.yml` |

Para reiniciar solo un servicio: `docker compose restart airflow-scheduler`.

## Atribución y licencia

El extractor HTML → Markdown y el formato Gold provienen de
[jacobounzueta/emcali-corpus](https://github.com/jacobounzueta/emcali-corpus)
(MIT, Jacobo Unzueta y Rommel Prieto). El corpus es información pública del portal
de EMCALI; la muestra incluida conserva la fuente en el front matter de cada
documento.

Este laboratorio se distribuye bajo licencia MIT.
