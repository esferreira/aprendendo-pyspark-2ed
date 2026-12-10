"""Exemplo 07 do Capitulo 3: mantendo a Spark UI aberta para inspecao visual."""

from pathlib import Path
import sys

from pyspark.sql import functions as F

from aprendendo_pyspark.formatacao import formatar_reais
from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_DADOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def main(pausar: bool = True) -> None:
    spark = criar_sessao("cap03_ex07_spark_ui")
    df_pedidos = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(CAMINHO_DADOS))
    )

    df_resumo = (
        df_pedidos.filter(F.col("status") == "entregue")
        .withColumn("valor_total", F.round(F.col("quantidade") * F.col("preco_unitario"), 2))
        .groupBy("regiao")
        .agg(
            F.count("*").alias("total_pedidos"),
            F.round(F.sum("valor_total"), 2).alias("faturamento"),
        )
        .orderBy(F.desc("faturamento"))
    )

    for linha in df_resumo.collect():
        print(
            f"{linha['regiao']:<13} | pedidos={linha['total_pedidos']:>4} | "
            f"{formatar_reais(linha['faturamento'])}"
        )

    url_ui = spark.sparkContext.uiWebUrl
    print(f"\nSpark UI ativa em: {url_ui}")
    if pausar:
        input("Abra o endereço acima no navegador e pressione Enter para encerrar...")
    spark.stop()


if __name__ == "__main__":
    nao_pausar = "--nao-pausar" in sys.argv
    main(pausar=not nao_pausar)
