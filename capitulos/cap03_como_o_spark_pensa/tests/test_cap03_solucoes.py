"""Testes automatizados para os exercicios do Capitulo 3.

Por padrao valida `solucoes_cap03.py`. Quando o leitor quiser testar as proprias
respostas, basta alternar a importacao para `exercicios.exercicios_cap03`.
"""

from pyspark.sql import functions as F
from pyspark.testing import assertDataFrameEqual

from capitulos.cap03_como_o_spark_pensa.solucoes.solucoes_cap03 import (
    auditar_particoes_sul,
    filtrar_pedidos_entregues_com_total,
    resumo_faturamento_por_regiao,
)


def test_verde_filtrar_entregues_sem_shuffle(df_pedidos_amostra) -> None:
    df_resultado = filtrar_pedidos_entregues_com_total(df_pedidos_amostra)

    assert df_resultado.columns == ["id_pedido", "regiao", "categoria", "valor_total"]
    plano_fisico = df_resultado._jdf.queryExecution().simpleString()
    assert "Exchange" not in plano_fisico

    esperado = df_pedidos_amostra.filter(F.col("status") == "entregue").count()
    assert df_resultado.count() == esperado


def test_amarelo_resumo_faturamento_por_regiao(spark, df_pedidos_amostra) -> None:
    dados_pequenos = [
        ("P1", "2026-01-10", "C1", "Sul", "Livros", 2, 50.0, "entregue"),
        ("P2", "2026-01-11", "C2", "Sul", "Casa", 1, 100.0, "entregue"),
        ("P3", "2026-01-12", "C3", "Sul", "Casa", 5, 100.0, "cancelado"),
        ("P4", "2026-01-13", "C4", "Norte", "Livros", 3, 40.0, "entregue"),
    ]
    colunas = df_pedidos_amostra.columns
    df_mini = spark.createDataFrame(dados_pequenos, schema=colunas)

    df_obtido = resumo_faturamento_por_regiao(df_mini)
    df_esperado = spark.createDataFrame(
        [
            ("Sul", 2, 200.0),
            ("Norte", 1, 120.0),
        ],
        schema="regiao STRING, qtd_pedidos BIGINT NOT NULL, faturamento_total DOUBLE",
    )
    assertDataFrameEqual(df_obtido, df_esperado)


def test_vermelho_auditar_particoes_sul(df_pedidos_amostra) -> None:
    metricas = auditar_particoes_sul(df_pedidos_amostra)

    contagem_real = df_pedidos_amostra.filter(F.col("regiao") == "Sul").count()
    assert metricas["contagem_sul"] == contagem_real
    assert metricas["particoes_com_dados"] >= 1
    assert metricas["houve_shuffle_no_filtro"] is False
