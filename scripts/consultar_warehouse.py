"""Consulta el Data Warehouse EMCALI y muestra un resumen.

Se ejecuta dentro de un contenedor de Airflow (tiene psycopg y las variables):
    docker compose exec -T airflow-worker python /opt/airflow/scripts/consultar_warehouse.py
"""

from __future__ import annotations

import os

import psycopg
from psycopg.conninfo import make_conninfo

conninfo = make_conninfo(
    host=os.getenv("WAREHOUSE_HOST", "warehouse"),
    port=int(os.getenv("WAREHOUSE_PORT", "5432")),
    dbname=os.getenv("WAREHOUSE_DB", "emcali"),
    user=os.getenv("WAREHOUSE_USER", "emcali"),
    password=os.getenv("WAREHOUSE_PASSWORD", "emcali"),
)

with psycopg.connect(conninfo) as conn:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*), count(DISTINCT section), coalesce(sum(word_count), 0) "
            "FROM emcali.documents"
        )
        total, secciones, palabras = cur.fetchone()
        print(f"Documentos: {total}")
        print(f"Secciones:  {secciones}")
        print(f"Palabras:   {palabras}")

        print("\nDocumentos por sección:")
        cur.execute(
            "SELECT section, count(*), sum(word_count) FROM emcali.documents "
            "GROUP BY section ORDER BY count(*) DESC, section"
        )
        for section, docs, words in cur.fetchall():
            print(f"  {section:55s} {docs:4d} docs  {words:7d} palabras")

        print("\nDocumentos más largos:")
        cur.execute(
            "SELECT title, word_count, render FROM emcali.documents "
            "ORDER BY word_count DESC LIMIT 5"
        )
        for title, words, render in cur.fetchall():
            print(f"  {words:5d}  {render:7s}  {title[:70]}")

        print("\nÚltimas cargas:")
        cur.execute(
            "SELECT load_id, dag_run_id, documentos, palabras, estado "
            "FROM emcali.load_runs ORDER BY load_id DESC LIMIT 3"
        )
        for load_id, dag_run_id, docs, words, estado in cur.fetchall():
            print(f"  #{load_id}  {docs} docs  {words} palabras  {estado}  ({dag_run_id})")
