"""Exemplo 06 do Capitulo 3: auditando codigo gerado por IA."""

from pathlib import Path
import time

from pyspark.sql import DataFrame, SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_DADOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def pipeline_suspeito_ia(df_pedidos: DataFrame) -> float:
    """Versao tipica gerada por IA com 3 problemas sutis de arquitetura/performance."""
    # Problema 1: repartition(200) cria shuffle antes mesmo de filtrar os dados.
    df_prep = df_pedidos.repartition(200)
    # Problema 2: acoes count() de depuracao no meio do pipeline disparam o DAG inteiro.
    _ = df_prep.count()

    df_filtrado = df_prep.filter(
        (F.col("regiao") == "Norte") & (F.col("status") == "entregue")
    )
    _ = df_filtrado.count()

    df_valor = df_filtrado.withColumn(
        "valor_total", F.col("quantidade") * F.col("preco_unitario")
    )
    # Problema 3: collect() traz tudo para o driver so para somar em Python puro.
    linhas = df_valor.select("valor_total").collect()
    return round(sum(float(r["valor_total"]) for r in linhas), 2)


def pipeline_corrigido(df_pedidos: DataFrame) -> float:
    """Versao corrigida: filtra antes, sem shuffle desnecessario, soma distribuida."""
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


def executar(spark: SparkSession | None = None) -> dict[str, object]:
    """Executa ambas as versoes e compara resultado, tempo e contagem de Exchange."""
    criada_localmente = spark is None
    if spark is None:
        spark = criar_sessao("cap03_ex06_desconfie_ia")

    try:
        df_pedidos = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(str(CAMINHO_DADOS))
        )

        t0 = time.perf_counter()
        total_ia = pipeline_suspeito_ia(df_pedidos)
        t1 = time.perf_counter()

        total_corrigido = pipeline_corrigido(df_pedidos)
        t2 = time.perf_counter()

        return {
            "total_ia": total_ia,
            "tempo_ia_s": round(t1 - t0, 4),
            "total_corrigido": total_corrigido,
            "tempo_corrigido_s": round(t2 - t1, 4),
        }
    finally:
        if criada_localmente:
            spark.stop()


if __name__ == "__main__":
    res = executar()
    print(f"Versao IA        -> total=R$ {res['total_ia']:,.2f} | tempo={res['tempo_ia_s']:.4f} s")
    print(f"Versao corrigida -> total=R$ {res['total_corrigido']:,.2f} | tempo={res['tempo_corrigido_s']:.4f} s")
