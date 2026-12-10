"""Testes de integridade para os exemplos executaveis do Capitulo 3."""

from capitulos.cap03_como_o_spark_pensa.exemplos import (
    ex01_arquitetura_e_versao,
    ex02_avaliacao_preguicosa,
    ex03_estreita_vs_larga,
    ex04_particoes_e_tarefas,
    ex05_quebre_de_proposito,
    ex06_desconfie_da_ia,
)


def test_ex01_arquitetura_e_versao(spark) -> None:
    info = ex01_arquitetura_e_versao.executar(spark)
    assert info["versao_spark"].startswith("4.3")
    assert info["paralelismo_padrao"] == 2


def test_ex02_avaliacao_preguicosa(spark) -> None:
    res = ex02_avaliacao_preguicosa.executar(spark)
    assert len(res["regioes"]) == 5
    total_entregues = sum(qtd for _, qtd, _ in res["regioes"])
    assert total_entregues > 10_000


def test_ex03_estreita_vs_larga(spark) -> None:
    planos = ex03_estreita_vs_larga.executar(spark)
    assert "Exchange" not in planos["plano_estreito"]
    assert "Exchange" in planos["plano_largo"]


def test_ex04_particoes_e_tarefas(spark) -> None:
    dist = ex04_particoes_e_tarefas.executar(spark)
    assert len(dist["repartition_4"]) == 4
    assert len(dist["coalesce_2"]) == 2
    assert sum(q for _, q in dist["repartition_4"]) == 15_000
    assert sum(q for _, q in dist["coalesce_2"]) == 15_000


def test_ex05_quebre_de_proposito(spark) -> None:
    res = ex05_quebre_de_proposito.executar(spark)
    assert "UNRESOLVED_COLUMN" in str(res["condicao_erro_1"])
    assert res["qtd_objetos_no_driver_collect"] == res["valor_agregado"]
    assert res["qtd_objetos_no_driver_agg"] == 1


def test_ex06_desconfie_da_ia(spark) -> None:
    res = ex06_desconfie_da_ia.executar(spark)
    assert res["total_ia"] == res["total_corrigido"]
    assert res["total_corrigido"] > 0
