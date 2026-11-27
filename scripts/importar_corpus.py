"""Importa el corpus EMCALI (capas bronze/silver/gold) al laboratorio de Airflow.

Uso:
    python3 scripts/importar_corpus.py --modo sample   # 30 documentos para el repo
    python3 scripts/importar_corpus.py --modo full     # 478 documentos en local
    python3 scripts/importar_corpus.py --modo both

No modifica el repositorio de origen: solo lee y copia.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

PROYECTO = Path(__file__).resolve().parents[1]
ORIGEN_POR_DEFECTO = Path(
    os.getenv("EMCALI_CORPUS_DIR", "../emcali-corpus/data")
)
CAMPOS = (
    "title",
    "slug",
    "section",
    "source_url",
    "canonical_url",
    "description",
    "captured_at",
    "render",
    "http_status",
    "language",
    "iframe_url",
    "lastmod",
    "content_sha256",
    "word_count",
)


def leer_corpus(origen: Path) -> list[dict]:
    index = origen / "gold" / "corpus.jsonl"
    if not index.is_file():
        raise FileNotFoundError(f"No existe {index}")
    registros = []
    for linea in index.read_text(encoding="utf-8").splitlines():
        if linea.strip():
            registros.append(json.loads(linea))
    if not registros:
        raise ValueError("El corpus.jsonl está vacío")
    return registros


def rutas_html(origen: Path, doc: dict) -> tuple[Path, Path]:
    base = origen / "raw" / doc["section"]
    return base / f"{doc['slug']}.html", base / f"{doc['slug']}.render.html"


def seleccionar_muestra(registros: list[dict], tamano: int) -> list[dict]:
    """Una página por sección + variedad de noticias y documentos con iframe."""
    por_seccion: dict[str, list[dict]] = {}
    for doc in registros:
        por_seccion.setdefault(doc["section"], []).append(doc)

    elegidos: list[dict] = []
    claves: set[tuple[str, str]] = set()

    def agregar(doc: dict) -> None:
        clave = (doc["section"], doc["slug"])
        if clave not in claves and len(elegidos) < tamano:
            claves.add(clave)
            elegidos.append(doc)

    # 1) El documento más rico de cada sección
    for seccion in sorted(por_seccion):
        docs = sorted(
            por_seccion[seccion],
            key=lambda d: (-int(d.get("word_count", 0)), d["slug"]),
        )
        agregar(docs[0])

    # 2) Al menos una noticia con iframe (para ejercitar .render.html)
    noticias_render = [
        d
        for d in registros
        if d["section"] == "noticias"
        and d.get("render") == "browser"
        and int(d.get("word_count", 0)) >= 300
    ]
    if noticias_render:
        agregar(max(noticias_render, key=lambda d: int(d["word_count"])))

    # 3) Rellenar con documentos sin iframe primero, para no inflar el repo
    resto = [d for d in registros if (d["section"], d["slug"]) not in claves]
    resto.sort(
        key=lambda d: (
            d.get("render") == "browser",
            -int(d.get("word_count", 0)),
            d["section"],
            d["slug"],
        )
    )
    for doc in resto:
        agregar(doc)

    return sorted(elegidos, key=lambda d: (d["section"], d["slug"]))


def copiar(registros: list[dict], origen: Path, destino: Path, modo: str) -> dict:
    bronze = destino / "bronze"
    if bronze.exists():
        shutil.rmtree(bronze)
    manifest_path = destino / "manifest.json"
    if manifest_path.exists():
        manifest_path.unlink()
    bronze.mkdir(parents=True, exist_ok=True)

    copiados = 0
    renders = 0
    bytes_totales = 0
    faltantes = []

    for doc in registros:
        wrapper, render = rutas_html(origen, doc)
        if not wrapper.is_file():
            faltantes.append(f"{doc['section']}/{doc['slug']}.html")
            continue
        destino_wrapper = bronze / doc["section"] / f"{doc['slug']}.html"
        destino_wrapper.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(wrapper, destino_wrapper)
        bytes_totales += destino_wrapper.stat().st_size

        if render.is_file():
            destino_render = bronze / doc["section"] / f"{doc['slug']}.render.html"
            shutil.copy2(render, destino_render)
            bytes_totales += destino_render.stat().st_size
            renders += 1
        elif doc.get("render") == "browser":
            faltantes.append(f"{doc['section']}/{doc['slug']}.render.html")
        copiados += 1

    if faltantes:
        raise FileNotFoundError(
            f"Faltan {len(faltantes)} archivos de bronze: {faltantes[:5]}"
        )

    manifest = {
        "modo": modo,
        "origen": "emcali-corpus/data",
        "generado_en": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        "total": len(registros),
        "renders": renders,
        "bytes_bronze": bytes_totales,
        "docs": [{campo: doc.get(campo) for campo in CAMPOS} for doc in registros],
    }
    (destino / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    return {
        "modo": modo,
        "docs": copiados,
        "renders": renders,
        "mb": round(bytes_totales / 1024 / 1024, 2),
        "destino": str(destino),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--origen", type=Path, default=ORIGEN_POR_DEFECTO)
    parser.add_argument("--modo", choices=("sample", "full", "both"), default="sample")
    parser.add_argument("--muestra", type=int, default=30)
    args = parser.parse_args()

    registros = leer_corpus(args.origen)
    print(f"Corpus de origen: {len(registros)} documentos en {args.origen}")

    if args.modo in ("sample", "both"):
        muestra = seleccionar_muestra(registros, args.muestra)
        resumen = copiar(muestra, args.origen, PROYECTO / "data", "sample")
        print(f"Muestra: {json.dumps(resumen, ensure_ascii=False)}")

    if args.modo in ("full", "both"):
        resumen = copiar(registros, args.origen, PROYECTO / "data_full", "full")
        print(f"Completo: {json.dumps(resumen, ensure_ascii=False)}")


if __name__ == "__main__":
    main()
