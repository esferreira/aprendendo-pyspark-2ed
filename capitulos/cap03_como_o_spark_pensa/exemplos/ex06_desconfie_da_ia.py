"""Exemplo 06 do Capitulo 3: auditando codigo gerado por IA com medicao justa."""

from pathlib import Path
import statistics
import time

from pyspark.sql import DataFrame, SparkSession, functions as F

from aprendendo_pyspark.formatacao import formatar_reais
from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_DADOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def pipeline_suspeito_ia(df_pedidos: DataFrame) -> float:
    df_prep = df_pedidos.repartition(200)
    _ = df_prep.count()

    df_filtrado = df_prep.filter(
        (F.col("regiao") == "Norte") & (F.col("status") == "entregue")
    )
    _ = df_filtrado.count()

    df_valor = df_filtrado.withColumn(
        "valor_total", F.col("quantidade") * F.col("preco_unitario")
    )
    linhas = df_valor.select("valor_total").collect()
    return round(sum(float(r["valor_total"]) for r in linhas), 2)


def pipeline_corrigido(df_pedidos: DataFrame) -> float:
    linha = (
        df_pedidos.filter(
            (F.col("regiao") == "Norte") & (F.col("status") == "entregue")
        )
        .agg(
            F.round(
                F.sum(F.col("quantidade") * F.col("preco_unitario")), 2
            ).alias("receita_norte")
        )
        .collect()[0]
    )
    return float(linha["receita_norte"] or 0.0)


def comparar_com_mediana(
    spark: SparkSession, repeticoes: int = 5
) -> dict[str, object]:
    df_pedidos = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(CAMINHO_DADOS))
    )

    # Aquecimento da JVM (descartado da medição para evitar viés a frio).
    _ = pipeline_corrigido(df_pedidos)
    _ = pipeline_suspeito_ia(df_pedidos)

    tempos_ia: list[float] = []
    tempos_corrigido: list[float] = []
    total_ia = 0.0
    total_corrigido = 0.0

    for rodada in range(repeticoes):
        if rodada % 2 == 0:
            ordem = ("ia", "corrigido")
        else:
            ordem = ("corrigido", "ia")

        for alvo in ordem:
            t0 = time.perf_counter()
            if alvo == "ia":
                total_ia = pipeline_suspeito_ia(df_pedidos)
                tempos_ia.append(round(time.perf_counter() - t0, 4))
            else:
                total_corrigido = pipeline_corrigido(df_pedidos)
                tempos_corrigido.append(round(time.perf_counter() - t0, 4))

    mediana_ia = round(statistics.median(tempos_ia), 4)
    mediana_corrigido = round(statistics.median(tempos_corrigido), 4)
    razao = round(mediana_ia / max(mediana_corrigido, 1e-6), 1)

    return {
        "total_ia": total_ia,
        "total_corrigido": total_corrigido,
        "tempos_ia_s": tempos_ia,
        "tempos_corrigido_s": tempos_corrigido,
        "mediana_ia_s": mediana_ia,
        "mediana_corrigido_s": mediana_corrigido,
        "razao_mediana": razao,
    }


if __name__ == "__main__":
    spark = criar_sessao("cap03_ex06_desconfie_ia")
    res = comparar_com_mediana(spark, repeticoes=5)
    print(f"Tempos IA ({len(res['tempos_ia_s'])} execuções):        {res['tempos_ia_s']}")
    print(f"Tempos corrigido ({len(res['tempos_corrigido_s'])} execuções): {res['tempos_corrigido_s']}")
    print(
        f"\nMediana versão IA:        {formatar_reais(res['total_ia'])} | "
        f"{res['mediana_ia_s']:.4f} s"
    )
    print(
        f"Mediana versão corrigida: {formatar_reais(res['total_corrigido'])} | "
        f"{res['mediana_corrigido_s']:.4f} s"
    )
    print(f"Razão (IA / corrigida):   ~{res['razao_mediana']}x mais lenta")
    spark.stop()
