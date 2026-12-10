"""Testes de integridade para os exemplos executaveis do Capitulo 3."""

from capitulos.cap03_como_o_spark_pensa.exemplos import (
    ex01_arquitetura_e_versao,
    ex02_avaliacao_preguicosa,
    ex03_estreita_vs_larga,
    ex04_particoes_e_tarefas,
    ex05_quebre_de_proposito,
    ex06_desconfie_da_ia,
)


def test_ex01_arquitetura_e_versao(spark, capsys) -> None:
    ex01_arquitetura_e_versao.inspecionar_sessao(spark)
    saida = capsys.readouterr().out
    assert "4.3" in saida
    assert "Paralelismo padrão:" in saida


def test_ex02_avaliacao_preguicosa(spark) -> None:
    res = ex02_avaliacao_preguicosa.medir_avaliacao_preguicosa(spark)
    assert len(res["regioes"]) == 5
    total_entregues = sum(qtd for _, qtd, _ in res["regioes"])
    assert total_entregues == 11_082


def test_ex03_estreita_vs_larga(spark) -> None:
    planos = ex03_estreita_vs_larga.comparar_planos(spark)
    assert "Exchange" not in planos["plano_estreito"]
    assert "Exchange" in planos["plano_largo"]
    assert "PushedFilters" in planos["plano_largo"]


def test_ex04_particoes_e_tarefas(spark) -> None:
    dist = ex04_particoes_e_tarefas.explorar_particoes(spark)
    assert len(dist["repartition_4"]) == 4
    assert len(dist["coalesce_2"]) == 2
    assert sum(q for _, q in dist["repartition_4"]) == 15_000
    assert sum(q for _, q in dist["coalesce_2"]) == 15_000
    assert dist["particoes_ativas_sem_coalesce"] == 4
    assert dist["particoes_ativas_com_coalesce_1"] == 1


def test_ex05_quebre_de_proposito(spark) -> None:
    res = ex05_quebre_de_proposito.demonstrar_erros(spark)
    assert "UNRESOLVED_COLUMN" in str(res["condicao_erro_1"])
    assert res["transformacao_passou"] is True
    assert "CAST_INVALID_INPUT" in str(res["condicao_erro_2"])
    assert res["linhas_culpadas"] == [("PED-03", "N/A")]
    assert res["qtd_objetos_no_driver_collect"] == res["valor_agregado"]
    assert res["qtd_objetos_no_driver_agg"] == 1


def test_ex06_desconfie_da_ia(spark) -> None:
    res = ex06_desconfie_da_ia.comparar_com_mediana(spark, repeticoes=2)
    assert res["total_ia"] == res["total_corrigido"]
    assert res["total_corrigido"] > 0
    assert res["mediana_ia_s"] > res["mediana_corrigido_s"]
