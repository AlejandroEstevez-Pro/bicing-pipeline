"""Descarga un mes del histórico de Bicing (Open Data BCN) y lo descomprime en data/raw."""
import sys
from pathlib import Path

import py7zr
import requests

API = "https://opendata-ajuntament.barcelona.cat/data/api/3/action/package_show"
DATASET = "estat-estacions-bicing"
RAW_DIR = Path("data/raw")


def find_resource(month: str) -> dict:
    """Busca el recurso cuyo nombre empieza por el mes indicado, p. ej. '2026_10'."""
    resp = requests.get(API, params={"id": DATASET}, timeout=60)
    resp.raise_for_status()
    for res in resp.json()["result"]["resources"]:
        if res["name"].startswith(month):
            return res
    raise ValueError(f"No hay datos publicados para {month}")


def download_month(month: str) -> Path:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    res = find_resource(month)
    archive = RAW_DIR / f"{month}.7z"

    if not archive.exists():
        print(f"Descargando {res['name']}...")
        with requests.get(res["url"], stream=True, timeout=300) as r:
            r.raise_for_status()
            with open(archive, "wb") as f:
                for chunk in r.iter_content(chunk_size=1024 * 1024):
                    f.write(chunk)

    out_dir = RAW_DIR / month
    out_dir.mkdir(exist_ok=True)
    with py7zr.SevenZipFile(archive, "r") as z:
        z.extractall(out_dir)

    print(f"Listo: {out_dir}")
    return out_dir


if __name__ == "__main__":
    download_month(sys.argv[1] if len(sys.argv) > 1 else "2026_10")