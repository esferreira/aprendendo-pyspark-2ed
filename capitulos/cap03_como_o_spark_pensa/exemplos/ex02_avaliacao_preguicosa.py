"""Exemplo 02 do Capitulo 3: medindo avaliacao preguicosa vs acao."""

from pathlib import Path
import time

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.formatacao import formatar_reais
from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_DADOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def medir_avaliacao_preguicosa(spark: SparkSession) -> dict[str, object]:
    t0 = time.perf_counter()
    df_bruto = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(CAMINHO_DADOS))
    )
    t1 = time.perf_counter()

    # Transformações: apenas adicionam degraus ao plano lógico (DAG).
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

    # Ação: dispara a leitura, os filtros e a agregação de fato.
    linhas_resultado = df_resumo.orderBy(F.desc("faturamento")).collect()
    t3 = time.perf_counter()

    return {
        "tempo_abertura_s": round(t1 - t0, 4),
        "tempo_montagem_s": round(t2 - t1, 4),
        "tempo_acao_s": round(t3 - t2, 4),
        "regioes": [
            (r["regiao"], r["total_pedidos"], r["faturamento"])
            for r in linhas_resultado
        ],
    }


if __name__ == "__main__":
    spark = criar_sessao("cap03_ex02_lazy")
    res = medir_avaliacao_preguicosa(spark)
    print(f"Tempo de abertura e inferência de esquema: {res['tempo_abertura_s']:.4f} s")
    print(f"Tempo de montagem das transformações:      {res['tempo_montagem_s']:.4f} s")
    print(f"Tempo da ação (execução real):             {res['tempo_acao_s']:.4f} s")
    print("\nResumo por região (pedidos entregues):")
    for regiao, qtd, fat in res["regioes"]:
        print(f"  {regiao:<13} | pedidos={qtd:>4} | faturamento={formatar_reais(fat)}")
    spark.stop()
