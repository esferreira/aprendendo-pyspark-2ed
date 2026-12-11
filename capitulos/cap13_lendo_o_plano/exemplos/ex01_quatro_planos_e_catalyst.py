"""Exemplo 1 do Cap. 13: Os quatro planos do Catalyst (Parsed, Analyzed, Optimized, Physical)."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap13_lendo_o_plano.exemplos._comum_cap13 import (
    capturar_plano,
    carregar_cvm_cap13,
)


def analisar_quatro_planos(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
) -> dict[str, object]:
    """Constroi consulta que evidencia constant folding, filter pushdown e column pruning."""
    df_cvm = carregar_cvm_cap13(spark, caminho_csv)

    # Expressao constante proposital (1000 * 1000 * 1000) e coluna derivada nao selecionada no final
    limiar_bilhao = F.lit(1000) * F.lit(1000) * F.lit(1000)
    consulta: DataFrame = (
        df_cvm.withColumn("patrimonio_bi", F.col("VL_PATRIM_LIQ") / limiar_bilhao)
        .withColumn("taxa_cota_total", F.col("VL_TOTAL") / F.coalesce(F.col("VL_QUOTA"), F.lit(1.0)))
        .filter(F.col("VL_PATRIM_LIQ") >= limiar_bilhao)
        .filter(F.col("NR_COTST") >= F.lit(10))
        .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "patrimonio_bi")
    )

    plano_estendido = capturar_plano(consulta, mode="extended")
    plano_formatado = capturar_plano(consulta, mode="formatted")
    plano_custo = capturar_plano(consulta, mode="cost")

    total_filtrado = consulta.count()
    return {
        "total_filtrado": int(total_filtrado),
        "plano_estendido": plano_estendido,
        "plano_formatado": plano_formatado,
        "plano_custo": plano_custo,
    }


def main() -> None:
    spark = criar_sessao("cap13_ex01_catalyst", master="local[2]", particoes_shuffle=4)
    try:
        res = analisar_quatro_planos(spark)
        print(f"Linhas que passaram no filtro (VL_PATRIM_LIQ >= 1B e NR_COTST >= 10): {res['total_filtrado']}")
        print("\n=== explain(mode='extended') — os 4 planos ===")
        print(res["plano_estendido"].strip())
        print("\n=== explain(mode='formatted') — visao resumida de leitura ===")
        print(res["plano_formatado"].strip())
        print("\n=== explain(mode='cost') — estimativas no plano otimizado ===")
        print(res["plano_custo"].strip())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
