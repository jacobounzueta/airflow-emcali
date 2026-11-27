"""DAG Medallion del corpus EMCALI.

Bronze (HTML crudo) -> Silver (Markdown) -> Gold (Markdown + índice) -> PostgreSQL.

El DAG no vuelve a la web: reprocesa el HTML ya capturado. El manifiesto
(`manifest.json`) describe los documentos y permite validar cobertura y hashes.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG, task

DATA_DIR = Path(os.getenv("EMCALI_DATA_DIR", "/opt/airflow/emcali/data"))
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
MANIFEST_PATH = DATA_DIR / "manifest.json"

WAREHOUSE = {
    "host": os.getenv("WAREHOUSE_HOST", "warehouse"),
    "port": int(os.getenv("WAREHOUSE_PORT", "5432")),
    "dbname": os.getenv("WAREHOUSE_DB", "emcali"),
    "user": os.getenv("WAREHOUSE_USER", "emcali"),
    "password": os.getenv("WAREHOUSE_PASSWORD", "emcali"),
}

DDL = """
CREATE SCHEMA IF NOT EXISTS emcali;

CREATE TABLE IF NOT EXISTS emcali.sections (
    section TEXT PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS emcali.documents (
    section        TEXT NOT NULL REFERENCES emcali.sections(section),
    slug           TEXT NOT NULL,
    title          TEXT NOT NULL,
    source_url     TEXT NOT NULL,
    canonical_url  TEXT,
    description    TEXT,
    render         TEXT,
    language       TEXT,
    word_count     INTEGER NOT NULL,
    content_sha256 CHAR(64) NOT NULL,
    body           TEXT NOT NULL,
    captured_at    TIMESTAMPTZ,
    loaded_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (section, slug)
);

CREATE INDEX IF NOT EXISTS idx_documents_section
    ON emcali.documents(section);

CREATE INDEX IF NOT EXISTS idx_documents_sha
    ON emcali.documents(content_sha256);

CREATE TABLE IF NOT EXISTS emcali.load_runs (
    load_id     BIGSERIAL PRIMARY KEY,
    dag_run_id  TEXT,
    started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    documentos  INTEGER,
    palabras    BIGINT,
    estado      TEXT NOT NULL DEFAULT 'ok'
);
"""


def leer_manifiesto() -> list[dict]:
    """Lee y valida el manifiesto generado por scripts/importar_corpus.py."""
    if not MANIFEST_PATH.is_file():
        raise FileNotFoundError(
            f"No existe {MANIFEST_PATH}. Ejecuta scripts/importar_corpus.py "
            "(o 'make full' / 'make sample')."
        )
    payload = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    docs = payload.get("docs", payload) if isinstance(payload, dict) else payload
    if not isinstance(docs, list) or not docs:
        raise ValueError("El manifiesto está vacío o mal formado")
    return docs


def ruta_bronze(doc: dict, sufijo: str = "") -> Path:
    return BRONZE_DIR / doc["section"] / f"{doc['slug']}{sufijo}.html"


def log_json(titulo: str, datos: dict) -> None:
    print(f"{titulo}: {json.dumps(datos, ensure_ascii=False, default=str)}")


@task
def validar_bronze() -> dict:
    """Comprueba que el manifiesto tenga su HTML (y render si es un iframe)."""
    docs = leer_manifiesto()
    faltantes: list[str] = []
    renders = 0

    for doc in docs:
        wrapper = ruta_bronze(doc)
        if not wrapper.is_file():
            faltantes.append(f"falta wrapper: {wrapper.relative_to(BRONZE_DIR)}")
            continue
        render = ruta_bronze(doc, ".render")
        if render.is_file():
            renders += 1
        elif doc.get("render") == "browser":
            faltantes.append(f"falta render: {render.relative_to(BRONZE_DIR)}")

    esperados = {f"{d['section']}/{d['slug']}.html" for d in docs}
    esperados |= {
        f"{d['section']}/{d['slug']}.render.html"
        for d in docs
        if ruta_bronze(d, ".render").is_file()
    }
    sobrantes = sorted(
        p.relative_to(BRONZE_DIR).as_posix()
        for p in BRONZE_DIR.rglob("*.html")
        if p.relative_to(BRONZE_DIR).as_posix() not in esperados
    )

    if faltantes:
        raise FileNotFoundError(
            f"{len(faltantes)} archivos de bronze faltantes; primeros: {faltantes[:5]}"
        )

    stats = {
        "documentos": len(docs),
        "wrappers": len(docs),
        "renders": renders,
        "html_sobrantes": len(sobrantes),
        "sobrantes_ejemplo": sobrantes[:5],
        "secciones": len({d["section"] for d in docs}),
    }
    log_json("Bronze validado", stats)
    return stats


@task
def transformar_a_silver() -> dict:
    """Reextrae Silver desde Bronze con el extractor HTML -> Markdown."""
    from emcali_corpus import gold
    from emcali_corpus.config import absolute_url
    from emcali_corpus.extracting import (
        compose_body,
        extract_document,
        find_content_frame,
    )

    docs = leer_manifiesto()
    if SILVER_DIR.exists():
        shutil.rmtree(SILVER_DIR)
    SILVER_DIR.mkdir(parents=True, exist_ok=True)

    palabras = 0
    coincidencias = 0
    discrepancias: list[str] = []

    for indice, doc in enumerate(docs, start=1):
        wrapper = ruta_bronze(doc).read_text(encoding="utf-8")
        url = absolute_url(doc["source_url"])
        frame = find_content_frame(wrapper, url)

        contenido = wrapper
        if frame:
            render = ruta_bronze(doc, ".render")
            if not render.is_file():
                raise FileNotFoundError(f"Falta el render de {doc['section']}/{doc['slug']}")
            contenido = render.read_text(encoding="utf-8")

        extraido = extract_document(
            contenido,
            source_url=url,
            title_hint=doc.get("title", ""),
            used_frame=bool(frame),
            frame_url=frame or "",
        )
        body = compose_body(extraido.title, extraido.body)
        gold.write_silver(body, doc["slug"], doc["section"], SILVER_DIR)

        sha = hashlib.sha256(body.encode("utf-8")).hexdigest()
        if sha == doc.get("content_sha256"):
            coincidencias += 1
        else:
            discrepancias.append(f"{doc['section']}/{doc['slug']}")
        palabras += len(body.split())

        if indice % 100 == 0:
            print(f"  silver: {indice}/{len(docs)} documentos")

    stats = {
        "documentos": len(docs),
        "palabras": palabras,
        "coincidencias_sha256": coincidencias,
        "discrepancias_sha256": len(discrepancias),
        "discrepancias_ejemplo": discrepancias[:5],
    }
    log_json("Silver generado", stats)

    if len(docs) == 0 or len(discrepancias) == len(docs):
        raise ValueError("Ningún documento se pudo reproducir desde bronze")
    return stats


@task
def integrar_a_gold() -> dict:
    """Añade front matter, escribe Gold y reconstruye corpus.jsonl."""
    from emcali_corpus import gold
    from emcali_corpus.models import CorpusDocument

    docs = leer_manifiesto()
    if GOLD_DIR.exists():
        shutil.rmtree(GOLD_DIR)
    GOLD_DIR.mkdir(parents=True, exist_ok=True)

    for doc in docs:
        silver = SILVER_DIR / doc["section"] / f"{doc['slug']}.md"
        body = silver.read_text(encoding="utf-8").rstrip()
        document = CorpusDocument(
            slug=doc["slug"],
            section=doc["section"],
            title=doc.get("title") or doc["slug"],
            body=body,
            source_url=doc["source_url"],
            canonical_url=doc.get("canonical_url") or doc["source_url"],
            description=doc.get("description") or "",
            captured_at=doc.get("captured_at") or "",
            render_mode=doc.get("render") or "http",
            http_status=int(doc.get("http_status") or 200),
            language=doc.get("language") or "es",
            iframe_url=doc.get("iframe_url") or "",
            lastmod=doc.get("lastmod") or "",
        )
        gold.write_document(document, GOLD_DIR)

    records = gold.rebuild_index_from_gold(GOLD_DIR)
    for record in records:
        record["silver_path"] = record["gold_path"].replace("data/gold/", "data/silver/")

    index_path = GOLD_DIR / "corpus.jsonl"
    gold.write_index(records, index_path)

    if len(records) != len(docs):
        raise ValueError(
            f"El índice tiene {len(records)} registros y el manifiesto {len(docs)}"
        )

    stats = {
        "documentos": len(docs),
        "registros_indice": len(records),
        "documentos_gold": len(list(GOLD_DIR.rglob("*.md"))),
        "indice_bytes": index_path.stat().st_size,
    }
    log_json("Gold generado", stats)
    return stats


@task
def verificar_calidad() -> dict:
    """Comprueba vacíos, palabras mínimas, duplicados y consistencia de capas."""
    docs = leer_manifiesto()
    vacios: list[str] = []
    cortos: list[str] = []
    hashes: dict[str, list[str]] = {}
    palabras = 0
    minimo = 10**9

    for doc in docs:
        silver = SILVER_DIR / doc["section"] / f"{doc['slug']}.md"
        body = silver.read_text(encoding="utf-8").strip() if silver.is_file() else ""
        if not body:
            vacios.append(f"{doc['section']}/{doc['slug']}")
            continue
        cantidad = len(body.split())
        palabras += cantidad
        minimo = min(minimo, cantidad)
        if cantidad < 15:
            cortos.append(f"{doc['section']}/{doc['slug']} ({cantidad})")
        sha = hashlib.sha256(body.encode("utf-8")).hexdigest()
        hashes.setdefault(sha, []).append(f"{doc['section']}/{doc['slug']}")

    duplicados = {sha: rutas for sha, rutas in hashes.items() if len(rutas) > 1}
    silver_files = len(list(SILVER_DIR.rglob("*.md")))
    gold_files = len(list(GOLD_DIR.rglob("*.md")))
    lineas_indice = 0
    index_path = GOLD_DIR / "corpus.jsonl"
    if index_path.is_file():
        lineas_indice = sum(
            1 for line in index_path.read_text(encoding="utf-8").splitlines() if line.strip()
        )

    stats = {
        "documentos": len(docs),
        "palabras": palabras,
        "min_palabras": minimo if docs else 0,
        "vacios": len(vacios),
        "cortos": len(cortos),
        "duplicados_grupos": len(duplicados),
        "duplicados_ejemplo": list(duplicados.values())[:5],
        "silver_files": silver_files,
        "gold_files": gold_files,
        "indice_registros": lineas_indice,
    }
    log_json("Calidad", stats)

    problemas = []
    if vacios:
        problemas.append(f"{len(vacios)} documentos vacíos")
    if cortos:
        problemas.append(f"{len(cortos)} documentos con menos de 15 palabras")
    if silver_files != len(docs):
        problemas.append(f"silver={silver_files} vs manifiesto={len(docs)}")
    if gold_files != len(docs):
        problemas.append(f"gold={gold_files} vs manifiesto={len(docs)}")
    if lineas_indice != len(docs):
        problemas.append(f"índice={lineas_indice} vs manifiesto={len(docs)}")
    if problemas:
        raise ValueError("; ".join(problemas))

    return stats


@task
def cargar_datawarehouse(**context) -> dict:
    """Carga Gold en PostgreSQL (esquema emcali) y verifica los conteos."""
    import psycopg
    from psycopg.conninfo import make_conninfo

    docs = leer_manifiesto()
    dag_run_id = str(context.get("run_id", "manual"))
    conninfo = make_conninfo(**WAREHOUSE)

    filas = []
    for doc in docs:
        silver = SILVER_DIR / doc["section"] / f"{doc['slug']}.md"
        body = silver.read_text(encoding="utf-8").strip()
        captured_at = doc.get("captured_at") or None
        if captured_at:
            captured_at = datetime.fromisoformat(captured_at)
        filas.append(
            (
                doc["section"],
                doc["slug"],
                doc.get("title") or doc["slug"],
                doc["source_url"],
                doc.get("canonical_url") or doc["source_url"],
                doc.get("description") or "",
                doc.get("render") or "http",
                doc.get("language") or "es",
                len(body.split()),
                hashlib.sha256(body.encode("utf-8")).hexdigest(),
                body,
                captured_at,
            )
        )

    secciones = sorted({doc["section"] for doc in docs})

    with psycopg.connect(conninfo) as conn:
        with conn.cursor() as cur:
            cur.execute(DDL)
            cur.execute("TRUNCATE TABLE emcali.documents")
            cur.executemany(
                "INSERT INTO emcali.sections(section) VALUES (%s) "
                "ON CONFLICT (section) DO NOTHING",
                [(seccion,) for seccion in secciones],
            )
            cur.executemany(
                """
                INSERT INTO emcali.documents (
                    section, slug, title, source_url, canonical_url, description,
                    render, language, word_count, content_sha256, body, captured_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                filas,
            )
            cur.execute(
                "INSERT INTO emcali.load_runs (dag_run_id, started_at, documentos, palabras, estado) "
                "VALUES (%s, clock_timestamp(), %s, %s, %s) RETURNING load_id",
                (dag_run_id, len(filas), sum(f[8] for f in filas), "ok"),
            )
            load_id = cur.fetchone()[0]
            cur.execute(
                "UPDATE emcali.load_runs SET finished_at = clock_timestamp() WHERE load_id = %s",
                (load_id,),
            )
        conn.commit()

        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*), count(DISTINCT section), coalesce(sum(word_count), 0) "
                "FROM emcali.documents"
            )
            total, secciones_db, palabras_db = cur.fetchone()

    if total != len(docs):
        raise ValueError(f"Warehouse tiene {total} filas y el manifiesto {len(docs)}")

    stats = {
        "load_id": load_id,
        "dag_run_id": dag_run_id,
        "documentos": total,
        "secciones": secciones_db,
        "palabras": int(palabras_db),
    }
    log_json("Warehouse cargado", stats)
    return stats


with DAG(
    dag_id="emcali_medallion_etl",
    description="Pipeline Medallion EMCALI: bronze -> silver -> gold -> PostgreSQL",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "jacobo",
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
    },
    tags=["etl", "medallion", "emcali"],
) as dag:
    bronze = validar_bronze()
    silver = transformar_a_silver()
    gold = integrar_a_gold()
    calidad = verificar_calidad()
    load = cargar_datawarehouse()

    bronze >> silver >> gold >> calidad >> load
