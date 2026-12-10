"""Exemplo 05 do Capitulo 3: quebrando de proposito (erro de schema vs erro na acao)."""

import logging
from pathlib import Path

from pyspark.errors import AnalysisException, NumberFormatException, PySparkException
from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_DADOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def demonstrar_erros(spark: SparkSession) -> dict[str, object]:
    df_pedidos = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(CAMINHO_DADOS))
    )

    # Silenciamos temporariamente o logger Python DataFrameQueryContextLogger
    # (errors/exceptions/base.py) para manter a saida didatica limpa.
    logger_qc = logging.getLogger("DataFrameQueryContextLogger")
    estado_anterior_logger = logger_qc.disabled
    logger_qc.disabled = True
    spark.sparkContext.setLogLevel("OFF")
    try:
        # Erro 1 (imediato na análise): coluna com nome errado.
        condicao_erro_1 = ""
        mensagem_erro_1 = ""
        try:
            _ = df_pedidos.select("preco_total")
        except AnalysisException as exc:
            condicao_erro_1 = exc.getCondition() or "AnalysisException"
            mensagem_erro_1 = str(exc).splitlines()[0]

        # Erro 2 (atrasado, só explode na ação!): valor "N/A" convertido para int no modo ANSI.
        dados_sujos = [
            ("PED-01", "100"),
            ("PED-02", "250"),
            ("PED-03", "N/A"),
            ("PED-04", "80"),
        ]
        df_sujo = spark.createDataFrame(dados_sujos, ["id_pedido", "valor_texto"])

        # A transformação passa sem erro algum (avaliação preguiçosa).
        df_convertido = df_sujo.withColumn(
            "valor_int", F.col("valor_texto").cast("int")
        )
        transformacao_passou = True

        condicao_erro_2 = ""
        mensagem_erro_2 = ""
        try:
            _ = df_convertido.collect()
        except (NumberFormatException, PySparkException) as exc:
            condicao_erro_2 = exc.getCondition() or type(exc).__name__
            mensagem_erro_2 = str(exc).splitlines()[0]

        # Diagnóstico: como encontrar exatamente qual linha falhou sem derrubar o job.
        linhas_invalidas = (
            df_sujo.withColumn("valor_seguro", F.expr("try_cast(valor_texto AS INT)"))
            .filter(F.col("valor_seguro").isNull() & F.col("valor_texto").isNotNull())
            .collect()
        )
        culpadas = [(r["id_pedido"], r["valor_texto"]) for r in linhas_invalidas]

        # Erro 3: trazer dados brutos com collect() vs agregação distribuída.
        linhas_driver = df_pedidos.filter(F.col("status") == "entregue").collect()
        agregado_cluster = (
            df_pedidos.filter(F.col("status") == "entregue")
            .agg(F.count("*").alias("total"))
            .collect()
        )
    finally:
        logger_qc.disabled = estado_anterior_logger
        spark.sparkContext.setLogLevel("ERROR")

    return {
        "condicao_erro_1": condicao_erro_1,
        "mensagem_erro_1": mensagem_erro_1,
        "transformacao_passou": transformacao_passou,
        "condicao_erro_2": condicao_erro_2,
        "mensagem_erro_2": mensagem_erro_2,
        "linhas_culpadas": culpadas,
        "qtd_objetos_no_driver_collect": len(linhas_driver),
        "qtd_objetos_no_driver_agg": len(agregado_cluster),
        "valor_agregado": agregado_cluster[0]["total"],
    }


if __name__ == "__main__":
    spark = criar_sessao("cap03_ex05_quebre")
    res = demonstrar_erros(spark)

    print("=== ERRO 1: COLUNA INEXISTENTE (ANÁLISE IMEDIATA) ===")
    print("Condição:", res["condicao_erro_1"])
    print("Mensagem:", res["mensagem_erro_1"])

    print("\n=== ERRO 2: DADO INVÁLIDO NO MODO ANSI (SÓ EXPLODE NA AÇÃO) ===")
    print("A transformação .cast('int') passou sem erro?", res["transformacao_passou"])
    print("Condição ao chamar .collect():", res["condicao_erro_2"])
    print("Mensagem ao chamar .collect():", res["mensagem_erro_2"])
    print("Linha(s) culpada(s) encontrada(s) com try_cast:", res["linhas_culpadas"])

    print("\n=== ERRO 3: COLLECT() NO DRIVER VS AGREGAÇÃO DISTRIBUÍDA ===")
    print(
        f"collect() bruto trouxe {res['qtd_objetos_no_driver_collect']} objetos Row "
        "para a memória do driver."
    )
    print(
        f"agg(count) trouxe {res['qtd_objetos_no_driver_agg']} objeto Row "
        f"(total={res['valor_agregado']})."
    )
    spark.stop()
