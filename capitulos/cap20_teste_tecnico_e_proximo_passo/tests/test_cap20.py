"""Testes automatizados para exemplos e exercicios do Capitulo 20."""

from __future__ import annotations

import pytest
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap20_teste_tecnico_e_proximo_passo.exemplos import (
    ex01_desafio_top_n_e_empate,
    ex02_desafio_join_explosao_e_nulos,
    ex03_desafio_sessoes_e_lacunas,
    ex04_desafio_ansi_e_spark_connect,
    ex05_quebre_e_desconfie_da_ia,
)
from capitulos.cap20_teste_tecnico_e_proximo_passo.exemplos._desafios_entrevista import (
    gerar_cliques_sessao,
    gerar_pedidos_e_promocoes,
    gerar_vendas_ranking,
)


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap20_teste_tecnico_e_proximo_passo",
        "exercicios_cap20",
        "solucoes_cap20",
        usando_gabarito,
    )


def test_cap20_ex01_ex02_ex03_ex05(spark) -> None:
    """Valida Top-N (ex01), join seguro (ex02), sessionization (ex03) e armadilhas (ex05)."""
    r1 = ex01_desafio_top_n_e_empate.demonstrar_top_n_com_empate(spark)
    assert len(r1["top2_row_number"]) == 4
    assert len(r1["top2_dense_rank"]) == 5  # inclui Mouse Pro + Teclado Mec empatados em 2o lugar
    assert r1["drk_com_produto_empate"] == [
        {"produto": "Mouse Pro", "drk_com_produto": 2},
        {"produto": "Teclado Mec", "drk_com_produto": 3},
    ]

    r2 = ex02_desafio_join_explosao_e_nulos.demonstrar_join_e_nulos(spark)
    assert r2["qtd_explodida"] == 4
    assert r2["qtd_segura"] == 3
    assert r2["receita_explodida"] == 650.0
    assert r2["receita_real"] == 450.0
    assert r2["tem_broadcast_hash_join"] is True
    assert r2["match_igual_sql"] == 2
    assert r2["match_eq_null_safe"] == 3

    r3 = ex03_desafio_sessoes_e_lacunas.demonstrar_sessionizacao(spark)
    assert r3["bordas_aprovadas"] is True

    r5 = ex05_quebre_e_desconfie_da_ia.executar_quebras_e_ia(spark)
    assert r5["qtd_igual_sql"] == 1
    assert r5["qtd_null_safe"] == 2
    assert "PySparkAssertionError" in str(r5["ia_falhou_borda"])


def test_cap20_ex04_ansi_e_spark_connect(spark) -> None:
    """Valida DIVIDE_BY_ZERO sob ANSI vs try_divide e execucao no Spark Connect."""
    r4 = ex04_desafio_ansi_e_spark_connect.demonstrar_ansi_e_connect(spark)
    assert "DIVIDE_BY_ZERO" in str(r4["erro_div_zero_ansi"])
    assert r4["tickets_try_divide"][0] is None
    assert r4["connect_is_remote"] is True
    assert "PySparkNotImplementedError" in str(r4["connect_erro_rdd"])


def test_verde_top_n_por_categoria_com_empate(spark, modulo_alvo) -> None:
    """[VERDE] Verifica Top-2 com dense_rank preservando empates e descartando nulos/negativos."""
    mod, arq = modulo_alvo
    df = gerar_vendas_ranking(spark)
    df_out = chamar_exercicio(mod.top_n_por_categoria_com_empate, "🟢 Aquecimento", arq, df, 2)
    produtos = [(r["categoria"], r["produto"], int(r["posicao"])) for r in df_out.collect()]
    assert produtos == [
        ("Eletronicos", "Monitor 27", 1),
        ("Eletronicos", "Mouse Pro", 2),
        ("Eletronicos", "Teclado Mec", 2),
        ("Livros", "Spark Avancado", 1),
        ("Livros", "SQL Pratico", 2),
    ]


def test_amarelo_enriquecer_sem_explosao_de_join(spark, modulo_alvo) -> None:
    """[AMARELO] Verifica pre-agregacao + broadcast join sem multiplicar pedidos nem propagar NULL."""
    mod, arq = modulo_alvo
    df_ped, df_promo = gerar_pedidos_e_promocoes(spark)
    df_out = chamar_exercicio(mod.enriquecer_sem_explosao_de_join, "🟡 Aplicação", arq, df_ped, df_promo)
    linhas = {r["id_pedido"]: (float(r["maior_desconto"]), float(r["valor_liquido"])) for r in df_out.collect()}
    assert linhas == {
        "P1": (0.15, 170.0),  # 2 * 100 * (1 - 0.15) = 170.0
        "P2": (0.0, 200.0),
        "P3": (0.0, 50.0),    # chave None nao casa com PROMO_ORFA
    }


def test_vermelho_construir_sessoes_de_usuario(spark, modulo_alvo) -> None:
    """[VERMELHO] Verifica sessionization com bordas exatas de 30 vs 31 min e multiplos usuarios."""
    mod, arq = modulo_alvo
    df_cliques = gerar_cliques_sessao(spark)
    df_out = chamar_exercicio(mod.construir_sessoes_de_usuario, "🔴 Desafio", arq, df_cliques, 30)
    resumo = df_out.select("id_usuario", "sessao_id", "qtd_cliques")
    esperado = spark.createDataFrame(
        [("U1", 1, 2), ("U1", 2, 1), ("U2", 1, 1)],
        schema=["id_usuario", "sessao_id", "qtd_cliques"],
    )
    assertDataFrameEqual(resumo, esperado, checkRowOrder=False)
