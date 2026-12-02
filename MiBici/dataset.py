"""
Ingesta reproducible de los datos abiertos de MiBici.
======================================================
Descarga automaticamente, desde el portal oficial
(https://www.mibici.net/es/datos-abiertos/), los archivos mensuales de
viajes y el catalogo de nomenclatura de estaciones para los anios
configurados en ``MiBici.config.YEARS_TO_DOWNLOAD``.

El proceso es:
    1. Descubre dinamicamente los enlaces de descarga reales (el portal no
       expone URLs predecibles: cada archivo tiene un ID interno distinto).
    2. Filtra solo los anios de interes.
    3. Descarga cada archivo de forma idempotente (si ya existe, lo omite)
       y resiliente (reintentos automaticos ante fallos de red).
    4. Calcula el hash SHA-256 y el numero de registros de cada archivo.
    5. Guarda un manifiesto de version de datos en formato JSON.

Uso:
    python -m MiBici.dataset
    python -m MiBici.dataset --years 2025 --years 2026 --force
"""

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
from typing import List, Optional
from urllib.parse import urljoin

from bs4 import BeautifulSoup
from loguru import logger
import requests
from requests.adapters import HTTPAdapter
from tqdm import tqdm
import typer
from urllib3.util.retry import Retry

from MiBici.config import (
    DATA_MANIFEST_PATH,
    MIBICI_BASE_URL,
    MIBICI_PORTAL_URL,
    RAW_DATA_DIR,
    YEARS_TO_DOWNLOAD,
)

app = typer.Typer()

USER_AGENT = "Mozilla/5.0 (compatible; proyecto-mibici-individual/1.0)"

# Patrones para reconocer los archivos en el HTML del portal.
PATRON_VIAJES = re.compile(r"datos_abiertos_(\d{4})_(\d{2})\.csv")
PATRON_NOMENCLATURA = re.compile(r"nomenclatura_(\d{4})_(\d{2})\.csv")


def construir_sesion_http() -> requests.Session:
    """Crea una sesion de ``requests`` con reintentos automaticos.

    Sin esto, un fallo transitorio de red (timeout, 502, 503) tumbaria
    todo el proceso de ingesta. Los reintentos con backoff exponencial
    hacen el proceso resiliente sin intervencion manual.
    """
    sesion = requests.Session()
    sesion.headers.update({"User-Agent": USER_AGENT})

    reintentos = Retry(
        total=5,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adaptador = HTTPAdapter(max_retries=reintentos)
    sesion.mount("https://", adaptador)
    sesion.mount("http://", adaptador)
    return sesion


def descubrir_archivos_viajes(sesion: requests.Session) -> List[dict]:
    """Descubre dinamicamente los archivos mensuales de viajes publicados.

    Hace scraping del portal de datos abiertos (las URLs reales de los CSV
    no son predecibles: cada archivo tiene un ID interno de asset distinto),
    y regresa una lista de diccionarios con anio, mes y URL absoluta,
    ordenada cronologicamente.
    """
    logger.info(f"Descubriendo archivos de viajes en {MIBICI_PORTAL_URL}")
    respuesta = sesion.get(MIBICI_PORTAL_URL, timeout=30)
    respuesta.raise_for_status()

    soup = BeautifulSoup(respuesta.text, "lxml")

    encontrados = []
    for enlace in soup.find_all("a", href=True):
        href = enlace["href"]
        match = PATRON_VIAJES.search(href)
        if match:
            anio, mes = int(match.group(1)), int(match.group(2))
            encontrados.append(
                {
                    "anio": anio,
                    "mes": mes,
                    "url": urljoin(MIBICI_BASE_URL, href),
                    "nombre_archivo": f"datos_abiertos_{anio}_{mes:02d}.csv",
                }
            )

    encontrados.sort(key=lambda item: (item["anio"], item["mes"]))
    logger.info(f"Se encontraron {len(encontrados)} archivos de viajes publicados en total.")
    return encontrados


def descubrir_archivo_nomenclatura(sesion: requests.Session) -> Optional[dict]:
    """Descubre el archivo de nomenclatura (catalogo de estaciones) vigente.

    MiBici publica un unico archivo de nomenclatura que se va actualizando;
    si el portal llegara a listar mas de uno, nos quedamos con el mas
    reciente segun el anio/mes incluido en su nombre.
    """
    respuesta = sesion.get(MIBICI_PORTAL_URL, timeout=30)
    respuesta.raise_for_status()
    soup = BeautifulSoup(respuesta.text, "lxml")

    candidatos = []
    for enlace in soup.find_all("a", href=True):
        href = enlace["href"]
        match = PATRON_NOMENCLATURA.search(href)
        if match:
            anio, mes = int(match.group(1)), int(match.group(2))
            candidatos.append(
                {
                    "anio": anio,
                    "mes": mes,
                    "url": urljoin(MIBICI_BASE_URL, href),
                    "nombre_archivo": f"nomenclatura_{anio}_{mes:02d}.csv",
                }
            )

    if not candidatos:
        logger.warning("No se encontro ningun archivo de nomenclatura en el portal.")
        return None

    mas_reciente = max(candidatos, key=lambda item: (item["anio"], item["mes"]))
    logger.info(f"Archivo de nomenclatura vigente: {mas_reciente['nombre_archivo']}")
    return mas_reciente


def filtrar_por_anios(archivos: List[dict], anios: List[int]) -> List[dict]:
    """Conserva solo los archivos cuyo anio esta dentro de ``anios``."""
    filtrados = [archivo for archivo in archivos if archivo["anio"] in anios]
    logger.info(f"{len(filtrados)} archivos coinciden con los anios {sorted(anios)}.")
    return filtrados


def descargar_archivo(
    sesion: requests.Session,
    url: str,
    destino: Path,
    forzar: bool = False,
) -> bool:
    """Descarga un archivo de forma idempotente, en modo streaming.

    Si ``destino`` ya existe y no es un archivo vacio, se omite la
    descarga (a menos que ``forzar=True``). El contenido se escribe por
    bloques para no cargar el archivo completo en memoria, y se valida
    que la respuesta no sea una pagina de error HTML disfrazada de CSV.

    Regresa ``True`` si se descargo el archivo, ``False`` si se omitio.
    """
    if destino.exists() and destino.stat().st_size > 0 and not forzar:
        logger.info(f"Ya existe '{destino.name}', se omite la descarga.")
        return False

    destino.parent.mkdir(parents=True, exist_ok=True)

    with sesion.get(url, stream=True, timeout=60) as respuesta:
        respuesta.raise_for_status()

        primer_bloque = next(respuesta.iter_content(chunk_size=1024), b"")
        if primer_bloque.lstrip().lower().startswith(b"<!doctype html") or primer_bloque.lstrip().lower().startswith(
            b"<html"
        ):
            raise ValueError(
                f"La respuesta de {url} parece ser una pagina HTML, no un CSV."
            )

        total_bytes = int(respuesta.headers.get("Content-Length", 0))
        with open(destino, "wb") as archivo, tqdm(
            total=total_bytes,
            unit="B",
            unit_scale=True,
            desc=destino.name,
            leave=False,
        ) as barra:
            archivo.write(primer_bloque)
            barra.update(len(primer_bloque))
            for bloque in respuesta.iter_content(chunk_size=8192):
                archivo.write(bloque)
                barra.update(len(bloque))

    logger.success(f"Descargado '{destino.name}' ({destino.stat().st_size} bytes).")
    return True


def calcular_sha256(archivo: Path) -> str:
    """Calcula el hash SHA-256 de un archivo, leyendolo por bloques."""
    sha256 = hashlib.sha256()
    with open(archivo, "rb") as f:
        for bloque in iter(lambda: f.read(8192), b""):
            sha256.update(bloque)
    return sha256.hexdigest()


def contar_registros(archivo: Path) -> int:
    """Cuenta las filas de datos de un CSV (sin contar el encabezado).

    Prueba primero UTF-8 y recurre a Latin-1 si falla, ya que la
    codificacion de los archivos de MiBici varia entre anios.
    """
    for encoding in ("utf-8", "latin-1"):
        try:
            with open(archivo, "r", encoding=encoding) as f:
                return sum(1 for _ in f) - 1
        except UnicodeDecodeError:
            continue
    raise ValueError(f"No se pudo leer '{archivo.name}' con utf-8 ni latin-1.")


def construir_entrada_manifiesto(archivo: Path, origen: dict) -> dict:
    """Construye el registro de manifiesto de un archivo descargado."""
    return {
        "nombre_archivo": archivo.name,
        "url_origen": origen["url"],
        "anio": origen["anio"],
        "mes": origen["mes"],
        "tamano_bytes": archivo.stat().st_size,
        "num_registros": contar_registros(archivo),
        "sha256": calcular_sha256(archivo),
    }


def guardar_manifiesto(entradas: List[dict], ruta_manifiesto: Path) -> None:
    """Guarda el manifiesto de version de datos como JSON versionable en Git."""
    manifiesto = {
        "generado_en": datetime.now(timezone.utc).isoformat(),
        "anios_incluidos": sorted({entrada["anio"] for entrada in entradas}),
        "num_archivos": len(entradas),
        "archivos": entradas,
    }
    ruta_manifiesto.parent.mkdir(parents=True, exist_ok=True)
    with open(ruta_manifiesto, "w", encoding="utf-8") as f:
        json.dump(manifiesto, f, indent=2, ensure_ascii=False)
    logger.success(f"Manifiesto de datos guardado en '{ruta_manifiesto}'.")


@app.command()
def main(
    years: List[int] = typer.Option(
        YEARS_TO_DOWNLOAD, "--years", help="Anios a descargar (repetir la bandera por cada anio)."
    ),
    output_dir: Path = typer.Option(RAW_DATA_DIR, "--output-dir", help="Carpeta destino de los CSV crudos."),
    manifest_path: Path = typer.Option(
        DATA_MANIFEST_PATH, "--manifest-path", help="Ruta del manifiesto JSON de version de datos."
    ),
    force: bool = typer.Option(False, "--force", help="Vuelve a descargar aunque el archivo ya exista."),
):
    """Descarga los viajes y la nomenclatura de estaciones de MiBici."""
    sesion = construir_sesion_http()

    archivos_viajes = descubrir_archivos_viajes(sesion)
    archivos_viajes = filtrar_por_anios(archivos_viajes, years)

    archivo_nomenclatura = descubrir_archivo_nomenclatura(sesion)

    entradas_manifiesto = []

    for origen in tqdm(archivos_viajes, desc="Viajes mensuales"):
        destino = output_dir / origen["nombre_archivo"]
        descargar_archivo(sesion, origen["url"], destino, forzar=force)
        entradas_manifiesto.append(construir_entrada_manifiesto(destino, origen))

    if archivo_nomenclatura is not None:
        destino = output_dir / archivo_nomenclatura["nombre_archivo"]
        descargar_archivo(sesion, archivo_nomenclatura["url"], destino, forzar=force)
        entradas_manifiesto.append(construir_entrada_manifiesto(destino, archivo_nomenclatura))

    guardar_manifiesto(entradas_manifiesto, manifest_path)
    logger.success("Ingesta de datos de MiBici completada.")


if __name__ == "__main__":
    app()
