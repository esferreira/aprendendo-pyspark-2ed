"""Testes automatizados para os exercicios do Capitulo 3.

Por padrao valida `exercicios/exercicios_cap03.py` (o codigo do leitor).
Use `uv run pytest --gabarito -v` para validar `solucoes/solucoes_cap03.py`.
"""

import pytest
from pyspark.sql import functions as F
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.diagnostico import plano_fisico
from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap03_como_o_spark_pensa",
        "exercicios_cap03",
        "solucoes_cap03",
        usando_gabarito,
    )


def test_verde_filtrar_entregues_sem_shuffle(df_pedidos_amostra, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    df_resultado = chamar_exercicio(
        mod.filtrar_pedidos_entregues_com_total,
        "🟢 Aquecimento",
        arq,
        df_pedidos_amostra,
    )

    assert df_resultado.columns == ["id_pedido", "regiao", "categoria", "valor_total"]
    assert "Exchange" not in plano_fisico(df_resultado)

    esperado = df_pedidos_amostra.filter(F.col("status") == "entregue").count()
    assert df_resultado.count() == esperado


def test_amarelo_resumo_faturamento_por_regiao(
    spark, df_pedidos_amostra, modulo_alvo
) -> None:
    mod, arq = modulo_alvo
    dados_pequenos = [
        ("P1", "2026-01-10", "C1", "Sul", "Livros", 2, 50.0, "entregue"),
        ("P2", "2026-01-11", "C2", "Sul", "Casa", 1, 100.0, "entregue"),
        ("P3", "2026-01-12", "C3", "Sul", "Casa", 5, 100.0, "cancelado"),
        ("P4", "2026-01-13", "C4", "Norte", "Livros", 3, 40.0, "entregue"),
    ]
    df_mini = spark.createDataFrame(dados_pequenos, schema=df_pedidos_amostra.columns)

    df_obtido = chamar_exercicio(
        mod.resumo_faturamento_por_regiao,
        "🟡 Aplicação",
        arq,
        df_mini,
    )
    df_esperado = spark.createDataFrame(
        [
            ("Sul", 2, 200.0),
            ("Norte", 1, 120.0),
        ],
        schema="regiao STRING, qtd_pedidos BIGINT NOT NULL, faturamento_total DOUBLE",
    )
    assertDataFrameEqual(df_obtido, df_esperado)


def test_vermelho_auditar_particoes_sul(df_pedidos_amostra, modulo_alvo) -> None:
    mod, arq = modulo_alvo
    metricas = chamar_exercicio(
        mod.auditar_particoes_sul,
        "🔴 Desafio",
        arq,
        df_pedidos_amostra,
    )

    contagem_real = df_pedidos_amostra.filter(F.col("regiao") == "Sul").count()
    assert metricas["contagem_sul"] == contagem_real
    assert metricas["particoes_com_dados"] >= 1
    assert metricas["houve_shuffle_no_filtro"] is False
