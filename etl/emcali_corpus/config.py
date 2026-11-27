"""Configuración mínima del paquete ETL EMCALI.

Adaptado de https://github.com/jacobounzueta/emcali-corpus (MIT).
Solo se conserva lo necesario para reprocesar bronze -> silver -> gold.
"""

from __future__ import annotations

import os
from pathlib import Path

DATA_DIR = Path(os.getenv("EMCALI_DATA_DIR", "/opt/airflow/emcali/data"))
RAW_DIR = DATA_DIR / "bronze"
PROCESSED_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
INDEX_PATH = GOLD_DIR / "corpus.jsonl"

BASE_URL = "https://www.emcali.com.co"
TRUSTED_RENDER_HOSTS = frozenset({"portalemcali.onrender.com"})


def absolute_url(path: str) -> str:
    """Convierte una ruta relativa del sitio en una URL absoluta."""
    if path.startswith(("http://", "https://")):
        return path
    return f"{BASE_URL}{path if path.startswith('/') else '/' + path}"
