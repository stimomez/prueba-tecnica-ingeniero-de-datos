"""
Módulo de transformación para el pipeline ETL.
Incluye: reemplazo de nulos, limpieza de strings/fechas/decimales/encoding,
y unificación de DataFrames de fuentes heterogéneas.
"""

import logging
import re
import unicodedata
from typing import Optional, Union

import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constantes de placeholder
# ---------------------------------------------------------------------------
PLACEHOLDER_EMAIL = "no_disponible@placeholder.com"
PLACEHOLDER_FECHA = pd.Timestamp("1900-01-01")
PLACEHOLDER_TEXTO = "NO DISPONIBLE"

_PATRON_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


# ---------------------------------------------------------------------------
# Reemplazo de nulos
# ---------------------------------------------------------------------------

def _es_columna_email(serie: pd.Series, umbral: float = 0.5) -> bool:
    no_nulos = serie.dropna().astype(str)
    if no_nulos.empty:
        return False
    return no_nulos.str.match(_PATRON_EMAIL).mean() >= umbral


def reemplazar_nulos(
    df: pd.DataFrame,
    columnas_email: Optional[list[str]] = None,
    columnas_fecha: Optional[list[str]] = None,
    columnas_texto: Optional[list[str]] = None,
    autodeteccion: bool = True,
) -> pd.DataFrame:
    """
    Rellena nulos según el tipo de columna:
      - Email  → no_disponible@placeholder.com
      - Fecha  → 1900-01-01
      - Texto  → NO DISPONIBLE
    Las listas explícitas tienen prioridad sobre la autodetección.
    """
    columnas_email = set(columnas_email or [])
    columnas_fecha = set(columnas_fecha or [])
    columnas_texto = set(columnas_texto or [])
    df = df.copy()

    nulos_iniciales = int(df.isna().sum().sum())
    logger.info("Valores nulos detectados antes de la transformación: %d", nulos_iniciales)

    columnas_asignadas = columnas_email | columnas_fecha | columnas_texto

    for col in df.columns:
        n_nulos = int(df[col].isna().sum())
        if n_nulos == 0:
            continue

        if col in columnas_email:
            tipo = "email"
        elif col in columnas_fecha:
            tipo = "fecha"
        elif col in columnas_texto:
            tipo = "texto"
        elif autodeteccion and col not in columnas_asignadas:
            if pd.api.types.is_datetime64_any_dtype(df[col]):
                tipo = "fecha"
            elif _es_columna_email(df[col]):
                tipo = "email"
            elif pd.api.types.is_object_dtype(df[col]) or isinstance(df[col].dtype, pd.StringDtype):
                tipo = "texto"
            else:
                logger.warning(
                    "Columna '%s' (%s) tiene %d nulos pero no es email/fecha/texto. Se omite.",
                    col, df[col].dtype, n_nulos,
                )
                continue
        else:
            continue

        if tipo == "email":
            df[col] = df[col].fillna(PLACEHOLDER_EMAIL)
        elif tipo == "fecha":
            if not pd.api.types.is_datetime64_any_dtype(df[col]):
                df[col] = pd.to_datetime(df[col], errors="coerce")
            df[col] = df[col].fillna(PLACEHOLDER_FECHA)
        elif tipo == "texto":
            df[col] = df[col].fillna(PLACEHOLDER_TEXTO)

        logger.info("Columna '%s' -> %d nulos reemplazados como [%s]", col, n_nulos, tipo)

    logger.info("Valores nulos restantes después de la transformación: %d", int(df.isna().sum().sum()))
    return df


# ---------------------------------------------------------------------------
# Limpieza de strings, fechas y decimales
# ---------------------------------------------------------------------------

def aplicar_trim(
    df: pd.DataFrame,
    columnas: Optional[list[str]] = None,
    colapsar_espacios: bool = True,
) -> pd.DataFrame:
    df = df.copy()
    cols = columnas or df.select_dtypes(include=["object", "string"]).columns.tolist()
    for col in cols:
        if col not in df.columns:
            logger.warning("Columna '%s' no existe, se omite.", col)
            continue
        serie = df[col].astype("string").str.strip()
        if colapsar_espacios:
            serie = serie.str.replace(r"\s+", " ", regex=True)
        df[col] = serie
        logger.info("Trim aplicado en columna '%s'", col)
    return df


def normalizar_fechas(
    df: pd.DataFrame,
    columnas: list[str],
    formato_salida: str = "%Y-%m-%d",
    dayfirst: bool = True,
    como_texto: bool = False,
) -> pd.DataFrame:
    df = df.copy()
    for col in columnas:
        if col not in df.columns:
            logger.warning("Columna '%s' no existe, se omite.", col)
            continue
        parseadas = pd.to_datetime(df[col], errors="coerce", dayfirst=dayfirst)
        n_invalidas = int(parseadas.isna().sum() - df[col].isna().sum())
        if n_invalidas > 0:
            logger.warning(
                "Columna '%s': %d valores no se pudieron parsear como fecha (-> NaT).",
                col, n_invalidas,
            )
        df[col] = parseadas.dt.strftime(formato_salida) if como_texto else parseadas
        logger.info("Fechas normalizadas en columna '%s'", col)
    return df


def normalizar_decimales(
    df: pd.DataFrame,
    columnas: list[str],
    a_numerico: bool = True,
) -> pd.DataFrame:
    """
    Normaliza separadores de miles y decimales inconsistentes:
      "1.234,56" → 1234.56  |  "1,234.56" → 1234.56  |  "$ 1.234,56" → 1234.56
    """
    df = df.copy()

    def _limpiar(valor) -> Optional[str]:
        if pd.isna(valor):
            return None
        s = re.sub(r"[^\d,.\-]", "", str(valor).strip())
        if s in ("", "-", ".", ","):
            return None
        tiene_coma = "," in s
        tiene_punto = "." in s
        if tiene_coma and tiene_punto:
            if s.rfind(",") > s.rfind("."):
                s = s.replace(".", "").replace(",", ".")
            else:
                s = s.replace(",", "")
        elif tiene_coma:
            s = s.replace(",", ".")
        return s

    for col in columnas:
        if col not in df.columns:
            logger.warning("Columna '%s' no existe, se omite.", col)
            continue
        limpia = df[col].map(_limpiar)
        df[col] = pd.to_numeric(limpia, errors="coerce") if a_numerico else limpia
        logger.info("Decimales normalizados en columna '%s'", col)
    return df


def normalizar_utf8(
    df: pd.DataFrame,
    columnas: Optional[list[str]] = None,
    forma: str = "NFC",
) -> pd.DataFrame:
    df = df.copy()
    cols = columnas or df.select_dtypes(include=["object", "string"]).columns.tolist()

    def _normalizar(valor):
        if pd.isna(valor):
            return valor
        texto = unicodedata.normalize(forma, str(valor))
        return "".join(
            c for c in texto if c in ("\t", "\n") or not unicodedata.category(c).startswith("C")
        )

    for col in cols:
        if col not in df.columns:
            logger.warning("Columna '%s' no existe, se omite.", col)
            continue
        df[col] = df[col].map(_normalizar)
        logger.info("Normalización UTF-8 (%s) aplicada en columna '%s'", forma, col)
    return df


def limpiar_datos(
    df: pd.DataFrame,
    columnas_fecha: Optional[list[str]] = None,
    columnas_decimal: Optional[list[str]] = None,
    colapsar_espacios: bool = True,
    forma_unicode: str = "NFC",
) -> pd.DataFrame:
    """
    Orquesta la limpieza en orden recomendado:
      1. Normalización UTF-8  2. Trim  3. Decimales  4. Fechas
    """
    logger.info("=== Inicio del pipeline de limpieza ===")
    df = normalizar_utf8(df, forma=forma_unicode)
    df = aplicar_trim(df, colapsar_espacios=colapsar_espacios)
    if columnas_decimal:
        df = normalizar_decimales(df, columnas=columnas_decimal)
    if columnas_fecha:
        df = normalizar_fechas(df, columnas=columnas_fecha)
    logger.info("=== Fin del pipeline de limpieza ===")
    return df


# ---------------------------------------------------------------------------
# Helper compartido por todas las funciones unir_fuentes_*
# ---------------------------------------------------------------------------

def _normalizar_encabezados(df: pd.DataFrame, mapeo: dict[str, str]) -> pd.DataFrame:
    """Normaliza columnas a minúsculas/strip y aplica el mapeo de renombrado."""
    df = df.copy()
    df.columns = [str(c).strip().lower() for c in df.columns]
    mapeo_norm = {k.strip().lower(): v for k, v in mapeo.items()}
    return df.rename(columns=mapeo_norm)


# ---------------------------------------------------------------------------
# Esquemas y unificación de fuentes — Clientes
# ---------------------------------------------------------------------------

ESQUEMA_CLIENTES = [
    "customer_id", "full_name", "email", "phone", "address", "city",
    "country", "registration_date", "tax_id", "is_active", "credit_limit",
    "customer_type",
]

MAPEO_CLIENTES_EN = {
    "customer_id": "customer_id", "email": "email", "phone": "phone",
    "address": "address", "city": "city", "country": "country",
    "registration_date": "registration_date", "tax_id": "tax_id",
    "is_active": "is_active", "credit_limit": "credit_limit",
}

MAPEO_CLIENTES_ES = {
    "idcliente": "customer_id", "nombrecompleto": "full_name",
    "correoelectronico": "email", "telefono": "phone", "direccion": "address",
    "ciudad": "city", "pais": "country", "fecharegistro": "registration_date",
    "rfc": "tax_id", "activo": "is_active", "limitecredito": "credit_limit",
    "tipocliente": "customer_type",
}


def unir_fuentes_clientes(
    df_en: pd.DataFrame,
    df_es: pd.DataFrame,
    columnas_nombre_en: tuple[str, ...] = ("first_name", "last_name"),
    agregar_origen: bool = True,
) -> pd.DataFrame:
    df_en = _normalizar_encabezados(df_en, MAPEO_CLIENTES_EN)

    cols_nombre = [c.strip().lower() for c in columnas_nombre_en]
    presentes = [c for c in cols_nombre if c in df_en.columns]
    if presentes:
        nombre = df_en[presentes[0]].fillna("").astype(str)
        for c in presentes[1:]:
            nombre = nombre + " " + df_en[c].fillna("").astype(str)
        df_en["full_name"] = nombre.str.replace(r"\s+", " ", regex=True).str.strip()
        df_en = df_en.drop(columns=presentes)
        logger.info("full_name creado en df inglés desde: %s", presentes)
    else:
        logger.warning("No se encontraron columnas de nombre %s en df inglés.", cols_nombre)

    df_es = _normalizar_encabezados(df_es, MAPEO_CLIENTES_ES)

    for df, etiqueta in ((df_en, "inglés"), (df_es, "español")):
        faltantes = [c for c in ESQUEMA_CLIENTES if c not in df.columns]
        for c in faltantes:
            df[c] = pd.NA
        if faltantes:
            logger.info("df %s: columnas agregadas como nulas -> %s", etiqueta, faltantes)

    df_en = df_en[ESQUEMA_CLIENTES].copy()
    df_es = df_es[ESQUEMA_CLIENTES].copy()

    if agregar_origen:
        df_en["origen"] = "en"
        df_es["origen"] = "es"

    df_unido = pd.concat([df_en, df_es], ignore_index=True)
    logger.info(
        "Unión completada: %d filas (en=%d, es=%d), %d columnas",
        df_unido.shape[0], df_en.shape[0], df_es.shape[0], df_unido.shape[1],
    )
    return df_unido


# ---------------------------------------------------------------------------
# Proveedores
# ---------------------------------------------------------------------------

ESQUEMA_PROVEEDORES = [
    "supplier_id", "company_name", "contact_name", "email", "phone",
    "address", "city", "country", "tax_id", "payment_terms", "is_active", "category",
]

MAPEO_PROVEEDORES_EN = {
    "supplier_id": "supplier_id", "company_name": "company_name",
    "contact_name": "contact_name", "email": "email", "phone": "phone",
    "address": "address", "city": "city", "country": "country",
    "tax_id": "tax_id", "payment_terms": "payment_terms", "is_active": "is_active",
}

MAPEO_PROVEEDORES_ES = {
    "idproveedor": "supplier_id", "razonsocial": "company_name",
    "nombrecontacto": "contact_name", "correo": "email", "telefono": "phone",
    "direccioncompleta": "address", "ciudad": "city", "pais": "country",
    "nit": "tax_id", "terminospago": "payment_terms", "activo": "is_active",
    "categoria": "category",
}


def unir_fuentes_proveedores(
    df_en: pd.DataFrame,
    df_es: pd.DataFrame,
    agregar_origen: bool = True,
) -> pd.DataFrame:
    df_en = _normalizar_encabezados(df_en, MAPEO_PROVEEDORES_EN)
    df_es = _normalizar_encabezados(df_es, MAPEO_PROVEEDORES_ES)

    for df, etiqueta in ((df_en, "inglés"), (df_es, "español")):
        faltantes = [c for c in ESQUEMA_PROVEEDORES if c not in df.columns]
        for c in faltantes:
            df[c] = pd.NA
        if faltantes:
            logger.info("df %s: columnas agregadas como nulas -> %s", etiqueta, faltantes)

    df_en = df_en[ESQUEMA_PROVEEDORES].copy()
    df_es = df_es[ESQUEMA_PROVEEDORES].copy()

    if agregar_origen:
        df_en["origen"] = "en"
        df_es["origen"] = "es"

    df_unido = pd.concat([df_en, df_es], ignore_index=True)
    logger.info(
        "Unión completada: %d filas (en=%d, es=%d), %d columnas",
        df_unido.shape[0], df_en.shape[0], df_es.shape[0], df_unido.shape[1],
    )
    return df_unido


# ---------------------------------------------------------------------------
# Productos
# ---------------------------------------------------------------------------

ESQUEMA_PRODUCTOS = [
    "product_id", "product_name", "category", "unit_price", "supplier_id",
    "sku", "description", "is_active", "created_date", "unit_of_measure",
]

MAPEO_PRODUCTOS_EN = {
    "product_id": "product_id", "product_name": "product_name",
    "category": "category", "unit_price": "unit_price", "supplier_id": "supplier_id",
    "sku": "sku", "description": "description", "is_active": "is_active",
    "created_date": "created_date",
}

MAPEO_PRODUCTOS_ES = {
    "idproducto": "product_id", "nombreproducto": "product_name",
    "categoria": "category", "preciounitario": "unit_price", "idproveedor": "supplier_id",
    "codigobarras": "sku", "descripcion": "description", "activo": "is_active",
    "fechacreacion": "created_date", "unidadmedida": "unit_of_measure",
}


def unir_fuentes_productos(
    df_en: pd.DataFrame,
    df_es: pd.DataFrame,
    agregar_origen: bool = True,
) -> pd.DataFrame:
    df_en = _normalizar_encabezados(df_en, MAPEO_PRODUCTOS_EN)
    df_es = _normalizar_encabezados(df_es, MAPEO_PRODUCTOS_ES)

    for df, etiqueta in ((df_en, "inglés"), (df_es, "español")):
        faltantes = [c for c in ESQUEMA_PRODUCTOS if c not in df.columns]
        for c in faltantes:
            df[c] = pd.NA
        if faltantes:
            logger.info("df %s: columnas agregadas como nulas -> %s", etiqueta, faltantes)

    df_en = df_en[ESQUEMA_PRODUCTOS].copy()
    df_es = df_es[ESQUEMA_PRODUCTOS].copy()

    if agregar_origen:
        df_en["origen"] = "en"
        df_es["origen"] = "es"

    df_unido = pd.concat([df_en, df_es], ignore_index=True)
    logger.info(
        "Unión completada: %d filas (en=%d, es=%d), %d columnas",
        df_unido.shape[0], df_en.shape[0], df_es.shape[0], df_unido.shape[1],
    )
    return df_unido


# ---------------------------------------------------------------------------
# Facturas
# ---------------------------------------------------------------------------

ESQUEMA_FACTURAS = [
    "invoice_id", "customer_id", "invoice_date", "due_date",
    "subtotal", "tax_amount", "total_amount", "status", "payment_method", "branch",
]

MAPEO_FACTURAS_EN = {
    "invoice_id": "invoice_id", "customer_id": "customer_id",
    "invoice_date": "invoice_date", "due_date": "due_date",
    "tax_amount": "tax_amount", "total_amount": "total_amount",
    "status": "status", "payment_method": "payment_method",
}

MAPEO_FACTURAS_ES = {
    "idfactura": "invoice_id", "idcliente": "customer_id",
    "fechafactura": "invoice_date", "fechavencimiento": "due_date",
    "subtotal": "subtotal", "iva": "tax_amount", "total": "total_amount",
    "estado": "status", "metodopago": "payment_method", "sucursal": "branch",
}


def unir_fuentes_facturas(
    df_en: pd.DataFrame,
    df_es: pd.DataFrame,
    calcular_subtotal_en: bool = True,
    agregar_origen: bool = True,
) -> pd.DataFrame:
    df_en = _normalizar_encabezados(df_en, MAPEO_FACTURAS_EN)
    df_es = _normalizar_encabezados(df_es, MAPEO_FACTURAS_ES)

    if "subtotal" not in df_en.columns:
        if calcular_subtotal_en and {"total_amount", "tax_amount"}.issubset(df_en.columns):
            df_en["subtotal"] = (
                pd.to_numeric(df_en["total_amount"], errors="coerce")
                - pd.to_numeric(df_en["tax_amount"], errors="coerce")
            )
            logger.info("df inglés: 'subtotal' calculado como total_amount - tax_amount")
        else:
            df_en["subtotal"] = pd.NA
            logger.info("df inglés: 'subtotal' agregado como nulo")

    for df, etiqueta in ((df_en, "inglés"), (df_es, "español")):
        faltantes = [c for c in ESQUEMA_FACTURAS if c not in df.columns]
        for c in faltantes:
            df[c] = pd.NA
        if faltantes:
            logger.info("df %s: columnas agregadas como nulas -> %s", etiqueta, faltantes)

    df_en = df_en[ESQUEMA_FACTURAS].copy()
    df_es = df_es[ESQUEMA_FACTURAS].copy()

    if agregar_origen:
        df_en["origen"] = "en"
        df_es["origen"] = "es"

    df_unido = pd.concat([df_en, df_es], ignore_index=True)
    logger.info(
        "Unión completada: %d filas (en=%d, es=%d), %d columnas",
        df_unido.shape[0], df_en.shape[0], df_es.shape[0], df_unido.shape[1],
    )
    return df_unido


# ---------------------------------------------------------------------------
# Líneas de factura
# ---------------------------------------------------------------------------

ESQUEMA_LINEAS = [
    "line_id", "invoice_id", "product_id", "quantity",
    "unit_price", "discount_pct", "line_total",
]

MAPEO_LINEAS_EN = {
    "line_id": "line_id", "invoice_id": "invoice_id", "product_id": "product_id",
    "quantity": "quantity", "unit_price": "unit_price",
    "discount_pct": "discount_pct", "line_total": "line_total",
}

MAPEO_LINEAS_ES = {
    "idlinea": "line_id", "idfactura": "invoice_id", "idproducto": "product_id",
    "cantidad": "quantity", "preciounitario": "unit_price",
    "descuento": "discount_pct", "totallinea": "line_total",
}


def unir_fuentes_lineas(
    df_en: pd.DataFrame,
    df_es: pd.DataFrame,
    agregar_origen: bool = True,
) -> pd.DataFrame:
    df_en = _normalizar_encabezados(df_en, MAPEO_LINEAS_EN)
    df_es = _normalizar_encabezados(df_es, MAPEO_LINEAS_ES)

    for df, etiqueta in ((df_en, "inglés"), (df_es, "español")):
        faltantes = [c for c in ESQUEMA_LINEAS if c not in df.columns]
        for c in faltantes:
            df[c] = pd.NA
        if faltantes:
            logger.info("df %s: columnas agregadas como nulas -> %s", etiqueta, faltantes)

    df_en = df_en[ESQUEMA_LINEAS].copy()
    df_es = df_es[ESQUEMA_LINEAS].copy()

    if agregar_origen:
        df_en["origen"] = "en"
        df_es["origen"] = "es"

    df_unido = pd.concat([df_en, df_es], ignore_index=True)
    logger.info(
        "Unión completada: %d filas (en=%d, es=%d), %d columnas",
        df_unido.shape[0], df_en.shape[0], df_es.shape[0], df_unido.shape[1],
    )
    return df_unido


# ---------------------------------------------------------------------------
# Pagos
# ---------------------------------------------------------------------------

ESQUEMA_PAGOS = [
    "payment_id", "invoice_id", "payment_date", "amount",
    "payment_method", "reference_number", "status", "bank", "commission",
]

MAPEO_PAGOS_EN = {
    "payment_id": "payment_id", "invoice_id": "invoice_id",
    "payment_date": "payment_date", "amount": "amount",
    "payment_method": "payment_method", "reference_number": "reference_number",
    "status": "status",
}

MAPEO_PAGOS_ES = {
    "idpago": "payment_id", "idfactura": "invoice_id", "fechapago": "payment_date",
    "monto": "amount", "metodopago": "payment_method", "referencia": "reference_number",
    "estado": "status", "banco": "bank", "comision": "commission",
}


def unir_fuentes_pagos(
    df_en: pd.DataFrame,
    df_es: pd.DataFrame,
    comision_en_cero: bool = False,
    agregar_origen: bool = True,
) -> pd.DataFrame:
    df_en = _normalizar_encabezados(df_en, MAPEO_PAGOS_EN)
    df_es = _normalizar_encabezados(df_es, MAPEO_PAGOS_ES)

    for df, etiqueta in ((df_en, "inglés"), (df_es, "español")):
        faltantes = [c for c in ESQUEMA_PAGOS if c not in df.columns]
        for c in faltantes:
            df[c] = pd.NA
        if faltantes:
            logger.info("df %s: columnas agregadas como nulas -> %s", etiqueta, faltantes)

    if comision_en_cero and "commission" in df_en.columns:
        df_en["commission"] = df_en["commission"].fillna(0)

    df_en = df_en[ESQUEMA_PAGOS].copy()
    df_es = df_es[ESQUEMA_PAGOS].copy()

    if agregar_origen:
        df_en["origen"] = "en"
        df_es["origen"] = "es"

    df_unido = pd.concat([df_en, df_es], ignore_index=True)
    logger.info(
        "Unión completada: %d filas (en=%d, es=%d), %d columnas",
        df_unido.shape[0], df_en.shape[0], df_es.shape[0], df_unido.shape[1],
    )
    return df_unido
