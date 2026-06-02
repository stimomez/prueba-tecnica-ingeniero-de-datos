"""
Módulo de informe de calidad de datos para el pipeline ETL.
Acumula hallazgos durante la ejecución y genera un reporte detallado.
"""

import logging
from datetime import datetime
from typing import Optional

import pandas as pd
from sqlalchemy import text

logger = logging.getLogger(__name__)

_PLACEHOLDER_EMAIL = "no_disponible@placeholder.com"
_PLACEHOLDER_FECHA = "1900-01-01"
_PLACEHOLDER_TEXTO = "NO DISPONIBLE"


class ReporteCalidad:
    """Acumulador de hallazgos de calidad; genera el informe al final del pipeline."""

    def __init__(self):
        self.inicio = datetime.now()
        # {entidad: {"extraidos": int, "cargados": int, "fuentes": str}}
        self._totales: dict[str, dict] = {}
        # [{"entidad", "columna", "placeholder", "cantidad"}]
        self._defaults: list[dict] = []
        # [{"entidad", "motivo", "cantidad"}]
        self._excluidos: list[dict] = []
        # [{"entidad", "nivel", "descripcion", "cantidad", "decision"}]
        self._hallazgos: list[dict] = []
        # entidad -> DataFrame con los duplicados detectados
        self._duplicados: dict[str, pd.DataFrame] = {}
        # DataFrame con pagos excedentes
        self._pagos_excedentes: Optional[pd.DataFrame] = None
        # [{"entidad", "columna", "cantidad"}] - fechas inválidas → NaT → 1900-01-01
        self._fechas_invalidas: list[dict] = []

    # ------------------------------------------------------------------
    # Registro durante el pipeline
    # ------------------------------------------------------------------

    def registrar_totales(self, entidad: str, extraidos: int, cargados: int, fuentes: str = ""):
        self._totales[entidad] = {
            "extraidos": extraidos,
            "cargados": cargados,
            "fuentes": fuentes,
        }

    def registrar_defaults(
        self, entidad: str, df_antes: pd.DataFrame, df_despues: pd.DataFrame
    ):
        """
        Compara el DF antes y después de reemplazar_nulos para contar cuántos
        nulos se llenaron con cada placeholder, columna por columna.
        """
        for col in df_antes.columns:
            n_antes = int(df_antes[col].isna().sum())
            if n_antes == 0:
                continue
            n_despues = int(df_despues[col].isna().sum())
            llenados = n_antes - n_despues
            if llenados <= 0:
                continue

            # Detectar qué placeholder se usó
            mask = df_antes[col].isna() & df_despues[col].notna()
            if not mask.any():
                continue
            muestra = str(df_despues[col][mask].iloc[0])

            if _PLACEHOLDER_EMAIL in muestra:
                placeholder = _PLACEHOLDER_EMAIL
            elif _PLACEHOLDER_FECHA in muestra:
                placeholder = _PLACEHOLDER_FECHA
            else:
                placeholder = _PLACEHOLDER_TEXTO

            self._defaults.append(
                {"entidad": entidad, "columna": col, "placeholder": placeholder, "cantidad": llenados}
            )

    def registrar_fechas_invalidas(self, entidad: str, df_postparse: pd.DataFrame, columnas: list[str]):
        """
        Registra fechas que quedaron como NaT después del parseo (formato no reconocido).
        Estas eventualmente se convierten en '1900-01-01' por reemplazar_nulos.
        """
        for col in columnas:
            if col not in df_postparse.columns:
                continue
            n_nat = int(df_postparse[col].isna().sum())
            if n_nat:
                self._fechas_invalidas.append({"entidad": entidad, "columna": col, "cantidad": n_nat})

    def registrar_excluidos(self, entidad: str, motivo: str, cantidad: int):
        if cantidad > 0:
            self._excluidos.append({"entidad": entidad, "motivo": motivo, "cantidad": cantidad})

    def agregar_hallazgo(
        self, entidad: str, nivel: str, descripcion: str, cantidad: int, decision: str
    ):
        self._hallazgos.append(
            {
                "entidad": entidad,
                "nivel": nivel,
                "descripcion": descripcion,
                "cantidad": cantidad,
                "decision": decision,
            }
        )

    # ------------------------------------------------------------------
    # Validaciones post-carga
    # ------------------------------------------------------------------

    def detectar_duplicados(
        self,
        entidad: str,
        df: pd.DataFrame,
        col_clave: str,
        col_origen: str = "origen",
    ) -> pd.DataFrame:
        """
        Detecta registros con la misma clave de negocio presentes en más de una fuente.
        Estrategia: cargar todos (surrogate key los distingue); documentar para revisión.
        """
        if col_clave not in df.columns or col_origen not in df.columns:
            return pd.DataFrame()

        validos = df[
            df[col_clave].notna()
            & (df[col_clave].astype(str) != _PLACEHOLDER_TEXTO)
            & (df[col_clave].astype(str).str.strip() != "")
        ]

        fuentes_por_clave = validos.groupby(col_clave)[col_origen].nunique()
        claves_multi = fuentes_por_clave[fuentes_por_clave > 1].index
        df_dupes = validos[validos[col_clave].isin(claves_multi)].copy()

        if not df_dupes.empty:
            self.agregar_hallazgo(
                entidad=entidad,
                nivel="criterio",
                descripcion=f"{len(df_dupes)} registros comparten '{col_clave}' entre múltiples fuentes",
                cantidad=len(df_dupes),
                decision=(
                    "Se cargan todos los registros. La IDENTITY key los diferencia y "
                    "source_system/source_id preservan la trazabilidad. "
                    "Se recomienda revisión manual para identificar el registro canónico."
                ),
            )

        self._duplicados[entidad] = df_dupes
        return df_dupes

    def detectar_pagos_excedentes(self, engine) -> pd.DataFrame:
        """
        Detecta facturas donde la suma de pagos supera el total_amount (> 0.01 de margen).
        """
        query = text("""
            SELECT
                i.invoice_number,
                i.source_system,
                i.total_amount,
                SUM(p.amount)                      AS total_pagado,
                SUM(p.amount) - i.total_amount     AS excedente
            FROM etl.Invoices  i
            JOIN etl.Payments  p ON p.invoice_id = i.invoice_id
            GROUP BY i.invoice_number, i.source_system, i.total_amount
            HAVING SUM(p.amount) > i.total_amount + 0.01
            ORDER BY excedente DESC
        """)
        with engine.connect() as conn:
            df = pd.read_sql(query, conn)

        self._pagos_excedentes = df
        if not df.empty:
            self.agregar_hallazgo(
                entidad="Payments",
                nivel="cero",
                descripcion=f"{len(df)} factura(s) con pagos acumulados que superan el total",
                cantidad=len(df),
                decision=(
                    "Documentado en el informe. Los pagos ya están cargados; "
                    "en producción validar antes de insertar y rechazar el excedente."
                ),
            )
        return df

    # ------------------------------------------------------------------
    # Generación del informe
    # ------------------------------------------------------------------

    def generar_texto(self) -> str:
        sep  = "=" * 70
        sep2 = "-" * 70
        lines = []

        def h1(titulo):
            lines.append("")
            lines.append(sep)
            lines.append(titulo)
            lines.append(sep)

        def h2(titulo):
            lines.append("")
            lines.append(titulo)
            lines.append(sep2)

        # ── Encabezado ────────────────────────────────────────────────
        h1(f"INFORME DE CALIDAD DE DATOS — ETL PIPELINE\nFecha: {self.inicio.strftime('%Y-%m-%d %H:%M:%S')}")

        # ── 1. Resumen de volúmenes ───────────────────────────────────
        h2("1. RESUMEN DE VOLÚMENES POR ENTIDAD")
        lines.append(f"  {'Entidad':<18} {'Fuentes':<14} {'Extraídos':>10} {'Cargados':>10} {'Descartados':>12}")
        lines.append(f"  {'-'*18} {'-'*14} {'-'*10} {'-'*10} {'-'*12}")
        total_ext = total_car = total_desc = 0
        for entidad, t in self._totales.items():
            desc = t["extraidos"] - t["cargados"]
            lines.append(
                f"  {entidad:<18} {t['fuentes']:<14} {t['extraidos']:>10} "
                f"{t['cargados']:>10} {desc:>12}"
            )
            total_ext  += t["extraidos"]
            total_car  += t["cargados"]
            total_desc += desc
        lines.append(f"  {'':18} {'':14} {'---':>10} {'---':>10} {'---':>12}")
        lines.append(f"  {'TOTAL':<18} {'':14} {total_ext:>10} {total_car:>10} {total_desc:>12}")

        # ── 2. Defaults aplicados (tolerancia alta) ───────────────────
        h2("2. REGISTROS MODIFICADOS CON DEFAULT (Tolerancia Alta)")
        if self._defaults:
            for d in sorted(self._defaults, key=lambda x: x["entidad"]):
                lines.append(
                    f"  [{d['entidad']:<14}] columna '{d['columna']}'  →  "
                    f"'{d['placeholder']}'  ({d['cantidad']} registros)"
                )
        else:
            lines.append("  Ninguno.")

        total_defaults = sum(d["cantidad"] for d in self._defaults)
        lines.append(f"\n  Total registros con algún default aplicado: {total_defaults} (filas×columna)")

        # ── 3. Registros excluidos (tolerancia cero) ──────────────────
        h2("3. REGISTROS EXCLUIDOS (Tolerancia Cero)")
        if self._excluidos:
            for e in self._excluidos:
                lines.append(f"  [{e['entidad']:<14}] {e['motivo']}  →  {e['cantidad']} registros")
        else:
            lines.append("  Ninguno.")

        total_exc = sum(e["cantidad"] for e in self._excluidos)
        lines.append(f"\n  Total registros excluidos: {total_exc}")

        # ── 4. Limpieza de tolerancia media ───────────────────────────
        h2("4. LIMPIEZA APLICADA (Tolerancia Media)")
        lines.append("  4.1  Codificación")
        lines.append("       SOURCE_B (Latin-1) → recodificado a UTF-8/NFC en todas las entidades.")
        lines.append("")
        lines.append("  4.2  Espacios en blanco")
        lines.append("       Trim de espacios al inicio/fin y colapso de espacios internos")
        lines.append("       aplicado en todas las columnas de texto de todas las entidades.")
        lines.append("")
        lines.append("  4.3  Fechas con formato inconsistente")
        lines.append("       SOURCE_A: ISO YYYY-MM-DD  →  normalizado a datetime.")
        lines.append("       SOURCE_B: DD/MM/YYYY      →  normalizado a datetime.")
        lines.append("       Parser de dos pasos para evitar swap día/mes en fechas ambiguas.")
        if self._fechas_invalidas:
            lines.append("       Fechas con formato no reconocido (convertidas a 1900-01-01):")
            for fi in self._fechas_invalidas:
                lines.append(
                    f"         [{fi['entidad']:<14}] columna '{fi['columna']}': {fi['cantidad']} fechas inválidas"
                )
        else:
            lines.append("       Sin fechas con formato no reconocido.")
        lines.append("")
        lines.append("  4.4  Decimales con formato inconsistente")
        lines.append("       SOURCE_B productos  PrecioUnitario : coma decimal  (\"299,99\" → 299.99)")
        lines.append("       SOURCE_B pagos      Monto          : punto de miles + coma decimal (\"1.450,00\" → 1450.00)")
        lines.append("       SOURCE_B pagos      Comision       : coma decimal  (\"43,50\" → 43.50)")
        lines.append("       SOURCE_B lineas     PrecioUnitario / TotalLinea : mismo patrón")
        lines.append("       SOURCE_B facturas   Subtotal/IVA/Total : formato ya correcto (punto decimal)")

        # ── 5. Pagos excedentes ───────────────────────────────────────
        h2("5. VALIDACIÓN: PAGOS QUE SUPERAN EL TOTAL DE LA FACTURA")
        df_exc = self._pagos_excedentes
        if df_exc is not None and not df_exc.empty:
            lines.append(f"  {len(df_exc)} factura(s) con pagos acumulados > total_amount:\n")
            lines.append(f"  {'Factura':<12} {'Fuente':<10} {'Total factura':>15} {'Total pagado':>14} {'Excedente':>11}")
            lines.append(f"  {'-'*12} {'-'*10} {'-'*15} {'-'*14} {'-'*11}")
            for _, row in df_exc.iterrows():
                lines.append(
                    f"  {row['invoice_number']:<12} {row['source_system']:<10} "
                    f"{row['total_amount']:>15.2f} {row['total_pagado']:>14.2f} "
                    f"{row['excedente']:>11.2f}"
                )
            lines.append(
                "\n  Decisión: documentado. En producción validar antes de insertar el pago."
            )
        else:
            lines.append("  Sin facturas con pagos excedentes.")

        # ── 6. Duplicados entre fuentes ───────────────────────────────
        h2("6. DUPLICADOS ENTRE FUENTES (A Criterio del Candidato)")
        hay_dupes = False
        for entidad, df_d in self._duplicados.items():
            if df_d is not None and not df_d.empty:
                hay_dupes = True
                col_clave = _detectar_col_clave(entidad)
                lines.append(f"  [{entidad}] — {len(df_d)} registros con clave repetida:")
                muestra = df_d[[col_clave, "origen"]].drop_duplicates() if col_clave in df_d.columns else df_d[["origen"]].drop_duplicates()
                for _, row in muestra.iterrows():
                    fila = "    " + "  |  ".join(f"{c}: {row[c]}" for c in muestra.columns)
                    lines.append(fila)
        if not hay_dupes:
            lines.append("  Sin duplicados de clave de negocio entre fuentes.")

        lines.append("")
        lines.append(
            "  Decisión adoptada: se cargan todos los registros. La IDENTITY key los "
            "diferencia y los campos source_system / source_id garantizan trazabilidad. "
            "Se recomienda revisión manual para determinar el registro canónico."
        )

        # ── 7. Hallazgos adicionales ──────────────────────────────────
        if self._hallazgos:
            h2("7. HALLAZGOS ADICIONALES")
            niveles = {"cero": "TOLERANCIA CERO", "criterio": "A CRITERIO", "alta": "TOLERANCIA ALTA", "media": "TOLERANCIA MEDIA"}
            for h in self._hallazgos:
                etiqueta = niveles.get(h["nivel"], h["nivel"].upper())
                lines.append(f"  [{h['entidad']}] [{etiqueta}]")
                lines.append(f"    Descripción : {h['descripcion']}")
                lines.append(f"    Afectados   : {h['cantidad']} registros")
                lines.append(f"    Decisión    : {h['decision']}")
                lines.append("")

        # ── Pie ───────────────────────────────────────────────────────
        lines.append("")
        lines.append(sep)
        lines.append("FIN DEL INFORME")
        lines.append(sep)

        return "\n".join(lines)

    def guardar(self, ruta: str = "informe_calidad.txt") -> str:
        texto = self.generar_texto()
        with open(ruta, "w", encoding="utf-8") as f:
            f.write(texto)
        logger.info("Informe de calidad guardado en '%s'.", ruta)
        return texto


# ---------------------------------------------------------------------------
# Helpers internos
# ---------------------------------------------------------------------------

def _detectar_col_clave(entidad: str) -> str:
    """Devuelve la columna de clave de negocio usada para detectar duplicados."""
    mapa = {
        "Customers": "tax_id",
        "Suppliers": "tax_id",
        "Products": "sku",
    }
    return mapa.get(entidad, "id")
