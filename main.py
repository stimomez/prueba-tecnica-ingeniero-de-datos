import logging

import pandas as pd
from sqlalchemy import text

from pipeline.calidad import ReporteCalidad
from pipeline.cargar import cargar_tabla, construir_conexion, preparar_para_carga
from pipeline.extraer import leer_csv
from pipeline.transformar import (
    limpiar_datos,
    reemplazar_nulos,
    unir_fuentes_clientes,
    unir_fuentes_facturas,
    unir_fuentes_lineas,
    unir_fuentes_pagos,
    unir_fuentes_productos,
    unir_fuentes_proveedores,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

MAPA_ORIGEN = {"en": "SOURCE_A", "es": "SOURCE_B"}


def _parsear_fechas_mixtas(
    df: pd.DataFrame,
    columnas: list[str],
    reporte: ReporteCalidad | None = None,
    entidad: str = "",
) -> pd.DataFrame:
    """
    Parsea columnas con formatos mixtos en dos pasos para evitar ambigüedad:
      1. %Y-%m-%d  → SOURCE_A (ISO estricto, sin riesgo de swap día/mes)
      2. %d/%m/%Y  → SOURCE_B (para los valores que fallaron en paso 1)
    """
    df = df.copy()
    for col in columnas:
        if col not in df.columns:
            continue
        parsed = pd.to_datetime(df[col], format="%Y-%m-%d", errors="coerce")
        mask = parsed.isna() & df[col].notna()
        if mask.any():
            parsed[mask] = pd.to_datetime(df[col][mask], format="%d/%m/%Y", errors="coerce")
        df[col] = parsed
        n_nat = int(df[col].isna().sum())
        if n_nat:
            logger.warning("Columna '%s': %d fechas no parseables (→ NaT).", col, n_nat)
            if reporte and entidad:
                reporte.registrar_fechas_invalidas(entidad, df[[col]], [col])
        else:
            logger.info("Fechas mixtas normalizadas en columna '%s'.", col)
    return df


# ---------------------------------------------------------------------------
# Columnas destino (DDL en sql/target_schema.sql)
# ---------------------------------------------------------------------------
COLUMNAS_CUSTOMERS = [
    "customer_id", "customer_code", "first_name", "last_name", "full_name",
    "email", "phone", "address", "city", "country", "tax_id",
    "registration_date", "credit_limit", "is_active",
    "source_system", "source_id", "created_at", "updated_at",
]
COLUMNAS_SUPPLIERS = [
    "supplier_id", "supplier_code", "company_name", "contact_name",
    "email", "phone", "address", "city", "country", "tax_id",
    "payment_terms", "is_active",
    "source_system", "source_id", "created_at", "updated_at",
]
COLUMNAS_PRODUCTS = [
    "product_id", "product_code", "product_name", "category", "unit_price",
    "supplier_id", "supplier_code", "sku", "description", "uom",
    "is_active", "created_date",
    "source_system", "source_id", "created_at", "updated_at",
]
COLUMNAS_INVOICES = [
    "invoice_id", "invoice_number", "customer_id", "customer_code",
    "invoice_date", "due_date", "subtotal", "tax_amount", "total_amount",
    "status", "payment_method",
    "source_system", "source_id", "created_at", "updated_at",
]
COLUMNAS_INVOICE_LINES = [
    "line_id", "invoice_id", "product_id", "product_code",
    "quantity", "unit_price", "discount_pct", "line_total",
    "source_system", "source_id", "created_at", "updated_at",
]
COLUMNAS_PAYMENTS = [
    "payment_id", "payment_number", "invoice_id", "invoice_code",
    "payment_date", "amount", "payment_method", "reference_number", "status",
    "source_system", "source_id", "created_at", "updated_at",
]


# ---------------------------------------------------------------------------
# Helpers de FK
# ---------------------------------------------------------------------------
def _leer_mapa(engine, tabla: str, col_pk: str) -> dict:
    """Devuelve {(source_system, source_id): surrogate_pk} para resolución de FK."""
    with engine.connect() as conn:
        df = pd.read_sql(
            text(f"SELECT source_system, source_id, {col_pk} FROM etl.[{tabla}]"),
            conn,
        )
    return {
        (str(r["source_system"]), str(r["source_id"])): r[col_pk]
        for _, r in df.iterrows()
    }


def _resolver_fk(
    df: pd.DataFrame,
    col_src: str,
    col_origen: str,
    mapa: dict,
    tabla_ref: str,
    nullable: bool = False,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Reemplaza IDs de origen por surrogate keys usando clave compuesta (source_system, source_id).
    - nullable=False: descarta filas sin match (tolerancia cero).
    - nullable=True:  mantiene la fila y deja la FK en NULL.
    """
    df = df.copy()
    surr = f"_surr_{col_src}"

    def _resolver_fila(row):
        val = row[col_src]
        if pd.isna(val) or str(val).strip() in ("", "nan", "None"):
            return pd.NA
        sys_name = MAPA_ORIGEN.get(str(row[col_origen]), str(row[col_origen]))
        return mapa.get((sys_name, str(val)))

    df[surr] = df.apply(_resolver_fila, axis=1)

    if nullable:
        sin_match = df[df[col_src].notna() & df[surr].isna()]
        if not sin_match.empty:
            logger.warning("FK opcional sin match en %s: %d filas (se deja NULL).", tabla_ref, len(sin_match))
        df[col_src] = pd.array(df[surr], dtype="Int64")
        return df.drop(columns=[surr]), pd.DataFrame()

    huerfanos = df[df[surr].isna()].copy()
    validos   = df[df[surr].notna()].copy()
    validos[col_src] = pd.array(validos[surr], dtype="Int64")
    validos = validos.drop(columns=[surr])

    if not huerfanos.empty:
        logger.warning(
            "FK huérfana en %s: %d registros descartados sin match en '%s'.",
            tabla_ref, len(huerfanos), col_src,
        )
    return validos, huerfanos


# ---------------------------------------------------------------------------
# Extracción + Transformación
# ---------------------------------------------------------------------------
def extraer_datos(reporte: ReporteCalidad) -> tuple:
    def _leer(ruta, encoding="utf-8"):
        return leer_csv(ruta, sep=",", encoding=encoding)

    # ── Clientes ──────────────────────────────────────────────────────
    df_clientes = unir_fuentes_clientes(
        _leer("data/source_a/customers.csv"),
        _leer("data/source_b/clientes.csv", "latin-1"),
    )
    df_clientes = limpiar_datos(df_clientes)
    df_clientes = _parsear_fechas_mixtas(df_clientes, ["registration_date"], reporte, "Customers")
    df_antes = df_clientes.copy()
    df_clientes = reemplazar_nulos(df_clientes)
    reporte.registrar_defaults("Customers", df_antes, df_clientes)

    # ── Proveedores ───────────────────────────────────────────────────
    df_proveedores = unir_fuentes_proveedores(
        _leer("data/source_a/suppliers.csv"),
        _leer("data/source_b/proveedores.csv", "latin-1"),
    )
    df_proveedores = limpiar_datos(df_proveedores)
    df_antes = df_proveedores.copy()
    df_proveedores = reemplazar_nulos(df_proveedores)
    reporte.registrar_defaults("Suppliers", df_antes, df_proveedores)

    # ── Productos — coma decimal SOURCE_B ("299,99") ──────────────────
    df_productos = unir_fuentes_productos(
        _leer("data/source_a/products.csv"),
        _leer("data/source_b/productos.csv", "latin-1"),
    )
    df_productos = limpiar_datos(df_productos, columnas_decimal=["unit_price"])
    df_productos = _parsear_fechas_mixtas(df_productos, ["created_date"], reporte, "Products")
    df_antes = df_productos.copy()
    df_productos = reemplazar_nulos(df_productos)
    reporte.registrar_defaults("Products", df_antes, df_productos)

    # ── Facturas — fechas DD/MM/YYYY SOURCE_B ─────────────────────────
    df_facturas = unir_fuentes_facturas(
        _leer("data/source_a/invoices.csv"),
        _leer("data/source_b/facturas.csv", "latin-1"),
    )
    df_facturas = limpiar_datos(
        df_facturas,
        columnas_decimal=["subtotal", "tax_amount", "total_amount"],
    )
    df_facturas = _parsear_fechas_mixtas(df_facturas, ["invoice_date", "due_date"], reporte, "Invoices")
    df_antes = df_facturas.copy()
    df_facturas = reemplazar_nulos(df_facturas)
    reporte.registrar_defaults("Invoices", df_antes, df_facturas)

    # ── Líneas de factura — coma decimal + punto de miles SOURCE_B ────
    df_lineas = unir_fuentes_lineas(
        _leer("data/source_a/invoice_lines.csv"),
        _leer("data/source_b/factura_lineas.csv", "latin-1"),
    )
    df_lineas = limpiar_datos(df_lineas, columnas_decimal=["unit_price", "line_total"])
    df_antes = df_lineas.copy()
    df_lineas = reemplazar_nulos(df_lineas)
    reporte.registrar_defaults("InvoiceLines", df_antes, df_lineas)

    # ── Pagos — coma decimal + fechas DD/MM/YYYY SOURCE_B ─────────────
    df_pagos = unir_fuentes_pagos(
        _leer("data/source_a/payments.csv"),
        _leer("data/source_b/pagos.csv", "latin-1"),
    )
    df_pagos = limpiar_datos(df_pagos, columnas_decimal=["amount", "commission"])
    df_pagos = _parsear_fechas_mixtas(df_pagos, ["payment_date"], reporte, "Payments")
    df_antes = df_pagos.copy()
    df_pagos = reemplazar_nulos(df_pagos)
    reporte.registrar_defaults("Payments", df_antes, df_pagos)

    return df_clientes, df_proveedores, df_productos, df_facturas, df_lineas, df_pagos


# ---------------------------------------------------------------------------
# Carga — orden respeta FK constraints: dimensiones → hechos
# ---------------------------------------------------------------------------
def cargar_datos(
    df_clientes: pd.DataFrame,
    df_proveedores: pd.DataFrame,
    df_productos: pd.DataFrame,
    df_facturas: pd.DataFrame,
    df_lineas: pd.DataFrame,
    df_pagos: pd.DataFrame,
    reporte: ReporteCalidad,
    servidor: str = "localhost,1433",
    base_datos: str = "ETL_DATA",
    usuario: str = "sa",
    password: str = "P@ssw0rd2025!",
) -> None:
    engine = construir_conexion(servidor, base_datos, usuario, password)
    logger.info("=== Inicio de la fase de carga ===")

    # Detectar duplicados entre fuentes antes de cualquier filtrado
    reporte.detectar_duplicados("Customers",  df_clientes,   "tax_id")
    reporte.detectar_duplicados("Suppliers",  df_proveedores, "tax_id")
    reporte.detectar_duplicados("Products",   df_productos,   "sku")

    # ── 1. Customers ──────────────────────────────────────────────────
    df = df_clientes.copy()
    split = df["full_name"].fillna("NO DISPONIBLE").str.split(" ", n=1, expand=True)
    df["first_name"] = split[0].fillna("NO DISPONIBLE")
    df["last_name"]  = split[1].fillna("NO DISPONIBLE") if 1 in split.columns else "NO DISPONIBLE"

    df_cust = preparar_para_carga(
        df,
        columnas_destino=COLUMNAS_CUSTOMERS,
        col_codigo_negocio=("customer_id", "customer_code"),
        col_source_id="source_id",
        pk_identity="customer_id",
    )
    cargar_tabla(df_cust, engine, "Customers")
    reporte.registrar_totales("Customers", len(df_clientes), len(df_cust), "SOURCE_A+B")
    map_customers = _leer_mapa(engine, "Customers", "customer_id")

    # ── 2. Suppliers ──────────────────────────────────────────────────
    df_supp = preparar_para_carga(
        df_proveedores,
        columnas_destino=COLUMNAS_SUPPLIERS,
        col_codigo_negocio=("supplier_id", "supplier_code"),
        col_source_id="source_id",
        pk_identity="supplier_id",
    )
    cargar_tabla(df_supp, engine, "Suppliers")
    reporte.registrar_totales("Suppliers", len(df_proveedores), len(df_supp), "SOURCE_A+B")
    map_suppliers = _leer_mapa(engine, "Suppliers", "supplier_id")

    # ── 3. Products ───────────────────────────────────────────────────
    df = df_productos.copy()
    if "unit_of_measure" in df.columns:
        df = df.rename(columns={"unit_of_measure": "uom"})
    df["supplier_code"] = df["supplier_id"].astype(str)
    df, _ = _resolver_fk(df, "supplier_id", "origen", map_suppliers, "Suppliers", nullable=True)

    df_prod = preparar_para_carga(
        df,
        columnas_destino=COLUMNAS_PRODUCTS,
        col_codigo_negocio=("product_id", "product_code"),
        col_source_id="source_id",
        pk_identity="product_id",
    )
    cargar_tabla(df_prod, engine, "Products")
    reporte.registrar_totales("Products", len(df_productos), len(df_prod), "SOURCE_A+B")
    map_products = _leer_mapa(engine, "Products", "product_id")

    # ── 4. Invoices ───────────────────────────────────────────────────
    df = df_facturas.copy()
    n_facturas_in = len(df)
    df["customer_code"] = df["customer_id"].astype(str)
    df, huerfanos_inv_cust = _resolver_fk(df, "customer_id", "origen", map_customers, "Customers")
    reporte.registrar_excluidos(
        "Invoices",
        "FK huérfana: customer_id no existe en etl.Customers",
        len(huerfanos_inv_cust),
    )
    df = df.rename(columns={"invoice_id": "_invoice_src_id"})

    df_inv = preparar_para_carga(
        df,
        columnas_destino=COLUMNAS_INVOICES,
        col_codigo_negocio=("_invoice_src_id", "invoice_number"),
        col_source_id="source_id",
        pk_identity="invoice_id",
    )
    cargar_tabla(df_inv, engine, "Invoices")
    reporte.registrar_totales("Invoices", n_facturas_in, len(df_inv), "SOURCE_A+B")
    map_invoices = _leer_mapa(engine, "Invoices", "invoice_id")

    # ── 5. InvoiceLines ───────────────────────────────────────────────
    df = df_lineas.copy()
    n_lineas_in = len(df)
    df["product_code"] = df["product_id"].astype(str)
    df, huerfanos_lineas = _resolver_fk(df, "invoice_id", "origen", map_invoices, "Invoices")
    reporte.registrar_excluidos(
        "InvoiceLines",
        "FK huérfana: invoice_id no existe en etl.Invoices",
        len(huerfanos_lineas),
    )
    df, _ = _resolver_fk(df, "product_id", "origen", map_products, "Products", nullable=True)

    df_lines = preparar_para_carga(
        df,
        columnas_destino=COLUMNAS_INVOICE_LINES,
        col_codigo_negocio=("line_id", "source_id"),
        col_source_id="source_id",
        pk_identity="line_id",
    )
    cargar_tabla(df_lines, engine, "InvoiceLines")
    reporte.registrar_totales("InvoiceLines", n_lineas_in, len(df_lines), "SOURCE_A+B")

    # ── 6. Payments ───────────────────────────────────────────────────
    df = df_pagos.copy()
    n_pagos_in = len(df)
    df["invoice_code"] = df["invoice_id"].astype(str)
    df, huerfanos_pagos = _resolver_fk(df, "invoice_id", "origen", map_invoices, "Invoices")
    reporte.registrar_excluidos(
        "Payments",
        "FK huérfana: invoice_id no existe en etl.Invoices",
        len(huerfanos_pagos),
    )
    df = df.rename(columns={"payment_id": "_payment_src_id"})

    df_pay = preparar_para_carga(
        df,
        columnas_destino=COLUMNAS_PAYMENTS,
        col_codigo_negocio=("_payment_src_id", "payment_number"),
        col_source_id="source_id",
        pk_identity="payment_id",
    )
    cargar_tabla(df_pay, engine, "Payments")
    reporte.registrar_totales("Payments", n_pagos_in, len(df_pay), "SOURCE_A+B")

    # ── Validaciones post-carga ───────────────────────────────────────
    reporte.detectar_pagos_excedentes(engine)

    logger.info("=== Carga completada ===")


# ---------------------------------------------------------------------------
# Punto de entrada
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    reporte = ReporteCalidad()

    dfs = extraer_datos(reporte)
    cargar_datos(*dfs, reporte=reporte)

    reporte.guardar("informe_calidad.txt")
