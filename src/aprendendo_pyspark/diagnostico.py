"""Helpers publicos de diagnostico de planos sem depender de APIs privadas (_jdf)."""

from contextlib import redirect_stdout
import io
import re

from pyspark.sql import DataFrame


def plano_fisico(df: DataFrame, modo: str = "simple") -> str:
    """Captura a saida oficial de df.explain() como string.

    Funciona via API publica do DataFrame sem acessar atributos internos JVM (_jdf).
    Valores aceitos para `modo`: 'simple', 'extended', 'codegen', 'cost', 'formatted'.
    """
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        df.explain(mode=modo)
    return buffer.getvalue().strip()


def normalizar_plano(plano: str) -> str:
    """Remove sufixos numericos internos (#id e plan_id=) para comparar planos equivalentes."""
    sem_cols = re.sub(r"#\d+", "#_", plano)
    return re.sub(r"plan_id=\d+", "plan_id=_", sem_cols)
