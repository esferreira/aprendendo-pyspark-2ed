"""Exemplo 05 do Capitulo 3: quebrando de proposito para entender erros reais."""

from pathlib import Path

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_DADOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def executar(spark: SparkSession | None = None) -> dict[str, object]:
    """Reproduz dois erros classicos: coluna inexistente e retorno excessivo com collect."""
    criada_localmente = spark is None
    if spark is None:
        spark = criar_sessao("cap03_ex05_quebre")

    try:
        df_pedidos = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(str(CAMINHO_DADOS))
        )

        # Erro 1: coluna com nome errado. No Spark Classic a analise ocorre na chamada
        # de transformacao (eager analysis) e ja lanca AnalysisException.
        erro_coluna = ""
        condicao_erro = ""
        try:
            _ = df_pedidos.select("preco_total")
        except AnalysisException as exc:
            condicao_erro = exc.getCondition() or "AnalysisException"
            erro_coluna = str(exc).splitlines()[0]

        # Erro 2: trazer toda a base para a memoria Python do driver com collect().
        linhas_driver = df_pedidos.filter(F.col("status") == "entregue").collect()
        agregado_cluster = (
            df_pedidos.filter(F.col("status") == "entregue")
            .agg(F.count("*").alias("total"))
            .collect()
        )

        return {
            "condicao_erro_1": condicao_erro,
            "mensagem_erro_1": erro_coluna,
            "qtd_objetos_no_driver_collect": len(linhas_driver),
            "qtd_objetos_no_driver_agg": len(agregado_cluster),
            "valor_agregado": agregado_cluster[0]["total"],
        }
    finally:
        if criada_localmente:
            spark.stop()


if __name__ == "__main__":
    res = executar()
    print("=== ERRO 1: COLUNA INEXISTENTE ===")
    print("Condition:", res["condicao_erro_1"])
    print("Mensagem: ", res["mensagem_erro_1"])
    print("\n=== ERRO 2: COLLECT() NO DRIVER VS AGREGACAO DISTRIBUIDA ===")
    print(
        f"collect() bruto trouxe {res['qtd_objetos_no_driver_collect']} objetos Row "
        "para a memoria do driver."
    )
    print(
        f"agg(count) trouxe {res['qtd_objetos_no_driver_agg']} objeto Row "
        f"(total={res['valor_agregado']})."
    )
