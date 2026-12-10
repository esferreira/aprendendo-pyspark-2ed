"""Exemplo 02 do Capitulo 3: medindo avaliacao preguicosa vs acao."""

from pathlib import Path
import time

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_DADOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def executar(spark: SparkSession | None = None) -> dict[str, object]:
    """Encadeia transformacoes (sem executar) e mede o disparo da acao."""
    criada_localmente = spark is None
    if spark is None:
        spark = criar_sessao("cap03_ex02_lazy")

    try:
        t0 = time.perf_counter()
        df_bruto = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(str(CAMINHO_DADOS))
        )
        t1 = time.perf_counter()

        # Transformacoes: apenas adicionam nos ao plano logico (DAG).
        df_filtrado = df_bruto.filter(F.col("status") == "entregue")
        df_com_total = df_filtrado.withColumn(
            "valor_total",
            F.round(F.col("quantidade") * F.col("preco_unitario"), 2),
        )
        df_resumo = df_com_total.groupBy("regiao").agg(
            F.count("*").alias("total_pedidos"),
            F.round(F.sum("valor_total"), 2).alias("faturamento"),
        )
        t2 = time.perf_counter()

        # Acao: dispara de fato a leitura do CSV, os filtros e a agregacao.
        linhas_resultado = df_resumo.orderBy(F.desc("faturamento")).collect()
        t3 = time.perf_counter()

        return {
            "tempo_leitura_schema_s": round(t1 - t0, 4),
            "tempo_montagem_dag_s": round(t2 - t1, 4),
            "tempo_acao_collect_s": round(t3 - t2, 4),
            "regioes": [
                (r["regiao"], r["total_pedidos"], r["faturamento"])
                for r in linhas_resultado
            ],
        }
    finally:
        if criada_localmente:
            spark.stop()


if __name__ == "__main__":
    resultado = executar()
    print(f"Tempo abertura/schema (read.csv): {resultado['tempo_leitura_schema_s']:.4f} s")
    print(f"Tempo montagem das transformacoes: {resultado['tempo_montagem_dag_s']:.4f} s")
    print(f"Tempo da acao (execucao real):     {resultado['tempo_acao_collect_s']:.4f} s")
    print("\nResumo por regiao (pedidos entregues):")
    for regiao, qtd, fat in resultado["regioes"]:
        print(f"  {regiao:<13} | pedidos={qtd:>4} | faturamento=R$ {fat:,.2f}")
