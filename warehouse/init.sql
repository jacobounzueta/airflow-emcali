-- Esquema del Data Warehouse EMCALI (Medallion: gold -> warehouse)
-- Este script se ejecuta al crear el volumen por primera vez.
-- El DAG también crea el esquema de forma idempotente.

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
