from pathlib import Path

from dotenv import load_dotenv
from loguru import logger

# Load environment variables from .env file if it exists
load_dotenv()

# Paths
PROJ_ROOT = Path(__file__).resolve().parents[1]
logger.info(f"PROJ_ROOT path is: {PROJ_ROOT}")

DATA_DIR = PROJ_ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
INTERIM_DATA_DIR = DATA_DIR / "interim"
PROCESSED_DATA_DIR = DATA_DIR / "processed"
EXTERNAL_DATA_DIR = DATA_DIR / "external"

MODELS_DIR = PROJ_ROOT / "models"

REPORTS_DIR = PROJ_ROOT / "reports"
FIGURES_DIR = REPORTS_DIR / "figures"

REFERENCES_DIR = PROJ_ROOT / "references"
DATA_MANIFEST_PATH = REFERENCES_DIR / "data_manifest.json"

# Fuente de datos abiertos de MiBici
MIBICI_BASE_URL = "https://www.mibici.net"
MIBICI_PORTAL_URL = f"{MIBICI_BASE_URL}/es/datos-abiertos/"

# Rango de fechas del proyecto (Pregunta P1).
# Se descargan todos los meses publicados dentro de estos anios; 2026 se
# actualiza mes a mes en el portal, por lo que se incluye automaticamente
# lo que este disponible al momento de ejecutar la ingesta.
YEARS_TO_DOWNLOAD = [2025, 2026]

# Semilla para reproducibilidad (particiones, modelos, etc.)
RANDOM_SEED = 42

# If tqdm is installed, configure loguru with tqdm.write
# https://github.com/Delgan/loguru/issues/135
try:
    from tqdm import tqdm

    logger.remove(0)
    logger.add(lambda msg: tqdm.write(msg, end=""), colorize=True)
except ModuleNotFoundError:
    pass
