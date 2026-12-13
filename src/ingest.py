"""Descarga un mes del histórico de Bicing (Open Data BCN) y lo descomprime en data/raw/<tipo>/<mes>.

Uso:
    python src/ingest.py 2026_10           # estado de las estaciones (por defecto)
    python src/ingest.py 2026_10 info      # información de las estaciones (nombre, coordenadas...)
"""
import sys
from pathlib import Path

import py7zr
import requests

API = "https://opendata-ajuntament.barcelona.cat/data/api/3/action/package_show"
DATASETS = {
    "status": "estat-estacions-bicing",
    "info": "informacio-estacions-bicing",
}
RAW_DIR = Path("data/raw")


def find_resource(dataset: str, month: str) -> dict:
    """Busca en el dataset el recurso cuyo nombre empieza por el mes, p. ej. '2026_10'."""
    resp = requests.get(API, params={"id": dataset}, timeout=60)
    resp.raise_for_status()
    for res in resp.json()["result"]["resources"]:
        if res["name"].startswith(month):
            return res
    raise ValueError(f"No hay datos publicados de {dataset} para {month}")


def download_month(month: str, kind: str = "status") -> Path:
    if kind not in DATASETS:
        raise ValueError(f"Tipo desconocido: {kind}. Usa uno de {list(DATASETS)}")

    base = RAW_DIR / kind
    base.mkdir(parents=True, exist_ok=True)
    archive = base / f"{month}.7z"

    if not archive.exists():
        res = find_resource(DATASETS[kind], month)
        print(f"Descargando {res['name']}...")
        with requests.get(res["url"], stream=True, timeout=300) as r:
            r.raise_for_status()
            with open(archive, "wb") as f:
                for chunk in r.iter_content(chunk_size=1024 * 1024):
                    f.write(chunk)

    out_dir = base / month
    out_dir.mkdir(exist_ok=True)
    with py7zr.SevenZipFile(archive, "r") as z:
        z.extractall(out_dir)

    print(f"Listo: {out_dir}")
    return out_dir


if __name__ == "__main__":
    month = sys.argv[1] if len(sys.argv) > 1 else "2026_10"
    kind = sys.argv[2] if len(sys.argv) > 2 else "status"
    download_month(month, kind)
