"""
Módulo de carga (LOAD) hacia el Data Warehouse en SQL Server.

Incluye:
  - construir_conexion(): arma el engine de SQLAlchemy para SQL Server.
  - preparar_para_carga(): alinea un DataFrame al esquema exacto de su tabla
    destino (linaje, auditoría, clave de negocio, columnas faltantes).
  - cargar_tabla(): inserta el DataFrame en la tabla destino del esquema 'etl'.

Requisitos (instalar en tu entorno):
    pip install sqlalchemy pyodbc
    + ODBC Driver 17/18 for SQL Server instalado en el sistema operativo.
"""

import logging
from datetime import datetime, timezone
from typing import Optional

import pandas as pd

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 1. CONEXIÓN
# ---------------------------------------------------------------------------
def construir_conexion(
    servidor: str,
    base_datos: str,
    usuario: Optional[str] = None,
    password: Optional[str] = None,
    driver: str = "ODBC Driver 18 for SQL Server",
    trusted_connection: bool = False,
    encrypt: bool = True,
    trust_server_certificate: bool = True,
    fast_executemany: bool = True,
):
    """
    Construye un engine de SQLAlchemy para SQL Server usando pyodbc.

    Args:
        servidor: Host/instancia, ej. "localhost" o "SERVIDOR\\INSTANCIA" o "host,1433".
        base_datos: Nombre de la base de datos.
        usuario, password: Credenciales para autenticación SQL (omitir si Windows).
        driver: Nombre del ODBC Driver instalado.
        trusted_connection: True para autenticación integrada de Windows.
        encrypt / trust_server_certificate: parámetros de cifrado de la conexión.
        fast_executemany: Acelera mucho las inserciones masivas con pyodbc.

    Returns:
        Engine de SQLAlchemy.
    """
    from urllib.parse import quote_plus
    from sqlalchemy import create_engine

    partes = [
        f"DRIVER={{{driver}}}",
        f"SERVER={servidor}",
        f"DATABASE={base_datos}",
        f"Encrypt={'yes' if encrypt else 'no'}",
        f"TrustServerCertificate={'yes' if trust_server_certificate else 'no'}",
    ]
    if trusted_connection:
        partes.append("Trusted_Connection=yes")
    else:
        partes.append(f"UID={usuario}")
        partes.append(f"PWD={password}")

    odbc_str = ";".join(partes)
    url = f"mssql+pyodbc:///?odbc_connect={quote_plus(odbc_str)}"

    engine = create_engine(url, fast_executemany=fast_executemany)
    logger.info("Engine de SQL Server creado para %s / %s", servidor, base_datos)
    return engine


# ---------------------------------------------------------------------------
# 2. PREPARACIÓN AL ESQUEMA DESTINO
# ---------------------------------------------------------------------------
def preparar_para_carga(
    df: pd.DataFrame,
    columnas_destino: list[str],
    col_codigo_negocio: tuple[str, str],
    col_source_id: str,
    col_origen: str = "origen",
    mapa_source_system: Optional[dict[str, str]] = None,
    pk_identity: Optional[str] = None,
) -> pd.DataFrame:
    """
    Alinea el DataFrame unificado al esquema exacto de la tabla destino.

    Pasos:
      1. Deriva source_system desde la columna de origen (en/es -> SOURCE_A/B...).
      2. Setea source_id con el ID de negocio que vino de la fuente.
      3. Crea la clave de negocio destino (ej. customer_code) desde el ID origen.
      4. Agrega created_at y updated_at (timestamp UTC actual).
      5. Quita la PK identity (la genera SQL Server).
      6. Agrega como nulas las columnas del destino que falten y reordena.

    Args:
        df: DataFrame unificado (salida de unir_fuentes_*).
        columnas_destino: Lista de columnas de la tabla destino, en orden.
        col_codigo_negocio: Tupla (col_origen_id, col_codigo_destino),
                            ej. ("customer_id", "customer_code").
        col_source_id: Nombre de la columna destino para el ID de la fuente,
                       ej. "source_id".
        col_origen: Columna en df que indica la fuente ('origen' por defecto).
        mapa_source_system: Mapeo {valor_origen: nombre_source_system}.
                            Ej. {"en": "SOURCE_A", "es": "SOURCE_B"}.
        pk_identity: Nombre de la PK identity a excluir (ej. "customer_id").

    Returns:
        DataFrame con exactamente las columnas del destino (sin la PK identity),
        listo para insertar.
    """
    df = df.copy()
    mapa_source_system = mapa_source_system or {"en": "SOURCE_A", "es": "SOURCE_B"}

    id_origen, codigo_destino = col_codigo_negocio

    # 3. Clave de negocio destino (ej. customer_code) y source_id desde el ID origen
    if id_origen in df.columns:
        df[codigo_destino] = df[id_origen].astype("string")
        df[col_source_id] = df[id_origen].astype("string")
    else:
        logger.warning("No se encontró la columna de ID origen '%s'.", id_origen)

    # 1-2. source_system desde la columna de origen
    if col_origen in df.columns:
        df["source_system"] = df[col_origen].map(mapa_source_system).fillna(df[col_origen])
    else:
        logger.warning("No se encontró la columna de origen '%s'.", col_origen)

    # 4. Auditoría
    ahora = datetime.now(timezone.utc).replace(tzinfo=None)  # datetime2 sin tz
    df["created_at"] = ahora
    df["updated_at"] = ahora

    # 5. Excluir la PK identity del destino
    columnas_objetivo = [c for c in columnas_destino if c != pk_identity]

    # 6. Agregar columnas faltantes como nulas y reordenar al esquema destino
    faltantes = [c for c in columnas_objetivo if c not in df.columns]
    for c in faltantes:
        df[c] = pd.NA
    if faltantes:
        logger.info("Columnas agregadas como nulas para el destino: %s", faltantes)

    sobrantes = [c for c in df.columns if c not in columnas_objetivo]
    if sobrantes:
        logger.info("Columnas del df que NO van al destino (se descartan): %s", sobrantes)

    df_final = df[columnas_objetivo].copy()
    logger.info("DataFrame preparado: %d filas, %d columnas destino", *df_final.shape)
    return df_final


# ---------------------------------------------------------------------------
# 3. CARGA
# ---------------------------------------------------------------------------
def cargar_tabla(
    df: pd.DataFrame,
    engine,
    tabla: str,
    esquema: str = "etl",
    if_exists: str = "append",
    chunksize: int = 1000,
) -> int:
    """
    Inserta el DataFrame en la tabla destino de SQL Server.

    Args:
        df: DataFrame ya preparado (columnas iguales al destino).
        engine: Engine de SQLAlchemy (de construir_conexion).
        tabla: Nombre de la tabla destino (sin esquema), ej. "Customers".
        esquema: Esquema destino. Por defecto "etl".
        if_exists: "append" (agregar), "replace" (recrea la tabla, evitar en DW),
                   o "fail".
        chunksize: Cantidad de filas por lote de inserción.

    Returns:
        Número de filas insertadas.
    """
    if if_exists == "replace":
        logger.warning(
            "if_exists='replace' recrea la tabla y PIERDE la definición DDL "
            "(PK, identity, tipos). En un DW usá 'append'."
        )

    filas = df.to_sql(
        name=tabla,
        con=engine,
        schema=esquema,
        if_exists=if_exists,
        index=False,
        chunksize=chunksize,
        method=None,  # con fast_executemany=True en el engine ya es rápido
    )
    n = len(df)
    logger.info("Carga completada en %s.%s: %d filas insertadas", esquema, tabla, n)
    return n
