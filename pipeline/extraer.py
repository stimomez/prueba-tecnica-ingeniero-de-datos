"""
Módulo de extracción para procesos ETL.
Funciones reutilizables para leer archivos CSV en DataFrames de pandas.
"""

import logging
from pathlib import Path
from typing import Optional, Union

import pandas as pd

# Configuración básica de logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)


def leer_csv(
    ruta: Union[str, Path],
    sep: str = ",",
    encoding: str = "utf-8",
    columnas: Optional[list[str]] = None,
    dtypes: Optional[dict] = None,
    parse_dates: Optional[list[str]] = None,
    nrows: Optional[int] = None,
    skip_blank_lines: bool = True,
) -> pd.DataFrame:
    """
    Lee un archivo CSV y lo convierte en un DataFrame de pandas.

    Args:
        ruta: Ruta al archivo CSV (string o Path).
        sep: Separador de columnas. Por defecto ",".
        encoding: Codificación del archivo. Por defecto "utf-8".
        columnas: Lista de columnas a cargar (usecols). None carga todas.
        dtypes: Diccionario {columna: tipo} para forzar tipos de datos.
        parse_dates: Lista de columnas a parsear como fechas.
        nrows: Número máximo de filas a leer (útil para muestreo/pruebas).
        skip_blank_lines: Si se ignoran las líneas en blanco.

    Returns:
        pd.DataFrame con los datos del CSV.

    Raises:
        FileNotFoundError: Si el archivo no existe.
        pd.errors.EmptyDataError: Si el archivo está vacío.
        Exception: Para cualquier otro error de lectura.
    """
    ruta = Path(ruta)

    # Validación de existencia
    if not ruta.exists():
        logger.error("El archivo no existe: %s", ruta)
        raise FileNotFoundError(f"No se encontró el archivo: {ruta}")

    if not ruta.is_file():
        logger.error("La ruta no es un archivo: %s", ruta)
        raise ValueError(f"La ruta no apunta a un archivo válido: {ruta}")

    try:
        logger.info("Leyendo archivo: %s", ruta.name)
        df = pd.read_csv(
            ruta,
            sep=sep,
            encoding=encoding,
            usecols=columnas,
            dtype=dtypes,
            parse_dates=parse_dates,
            nrows=nrows,
            skip_blank_lines=skip_blank_lines,
        )
        logger.info(
            "Lectura exitosa: %d filas, %d columnas",
            df.shape[0],
            df.shape[1],
        )
        return df

    except pd.errors.EmptyDataError:
        logger.error("El archivo está vacío: %s", ruta)
        raise
    except UnicodeDecodeError:
        logger.error(
            "Error de codificación con '%s'. Probá con 'latin-1' o 'utf-8-sig'.",
            encoding,
        )
        raise
    except Exception as e:
        logger.error("Error inesperado al leer %s: %s", ruta, e)
        raise


