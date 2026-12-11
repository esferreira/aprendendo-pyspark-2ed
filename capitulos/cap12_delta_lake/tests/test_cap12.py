"""Testes automatizados para exemplos e exercicios do Capitulo 12 (Delta Lake)."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import sys

import pytest

from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio

TEM_DELTA = importlib.util.find_spec("delta") is not None
PULAR_DELTA = pytest.mark.skipif(
    (sys.platform == "win32" and not os.environ.get("HADOOP_HOME")) or not TEM_DELTA,
    reason=(
        "Capitulo 12 (Delta Lake 4.4.1 + Spark 4.2.0) exige o conteiner Delta do livro: "
        'docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed-delta '
        "pytest capitulos/cap12_delta_lake/tests -v"
    ),
)


@pytest.fixture(scope="module")
def spark_delta():
    """Sessao Spark configurada com extensoes e catalogo Delta Lake."""
    from capitulos.cap12_delta_lake.exemplos._delta_sessao import criar_sessao_delta

    sessao = criar_sessao_delta("pytest_cap12_delta", master="local[2]", memoria_driver="512m")
    yield sessao
    sessao.stop()


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap12_delta_lake",
        "exercicios_cap12",
        "solucoes_cap12",
        usando_gabarito,
    )


def _gerar_csv_sintetico_cap12(destino: Path) -> Path:
    linhas = [
        "TP_FUNDO_CLASSE;CNPJ_FUNDO_CLASSE;ID_SUBCLASSE;DT_COMPTC;VL_TOTAL;VL_QUOTA;VL_PATRIM_LIQ;CAPTC_DIA;RESG_DIA;NR_COTST"
    ]
    for i in range(300):
        cnpj = f"{i % 60:02d}.000.000/0001-{(i % 60):02d}"
        data = f"2026-11-{(i // 60) + 3:02d}"
        pl = 1_200_000_000.0 if i % 10 == 0 else 80_000_000.0
        linhas.append(f"CLASSES - FIF;{cnpj};;{data};{pl};10.5;{pl};500.0;100.0;120")
    destino.write_text("\n".join(linhas) + "\n", encoding="utf-8")
    return destino


@PULAR_DELTA
def test_cap12_exemplos_delta_ponta_a_ponta(spark_delta, tmp_path: Path) -> None:
    from capitulos.cap12_delta_lake.exemplos import (
        ex01_parquet_vs_delta_acid_e_log,
        ex02_time_travel_e_merge_idempotente,
        ex03_evolucao_schema_optimize_vacuum,
        ex04_deletion_vectors_e_liquid_clustering,
        ex05_quebre_e_desconfie_da_ia,
    )

    csv_sint = _gerar_csv_sintetico_cap12(tmp_path / "cvm_delta.csv")

    res1 = ex01_parquet_vs_delta_acid_e_log.comparar_atomicidade_e_log(
        spark_delta, caminho_csv=csv_sint, pasta_base=tmp_path / "ex01", limite_cnpjs=40
    )
    assert res1["delta_pos_falha"] == res1["linhas_v0"]
    assert "00000000000000000000.json" in res1["arquivos_delta_log"]

    res2 = ex02_time_travel_e_merge_idempotente.demonstrar_time_travel_e_merge(
        spark_delta, caminho_csv=csv_sint, pasta_base=tmp_path / "ex02", limite_cnpjs=40
    )
    assert res2["idempotente"] is True
    assert res2["restore_igual_v0"] is True

    res3 = ex03_evolucao_schema_optimize_vacuum.demonstrar_schema_optimize_e_vacuum(
        spark_delta, caminho_csv=csv_sint, pasta_base=tmp_path / "ex03"
    )
    assert res3["erro_schema"] != ""
    assert "PORTE_CLASSE" in res3["colunas_pos_evolucao"]
    assert res3["ativos_depois"] < res3["ativos_antes"]
    assert res3["n_pos_vacuum"] == res3["n_com_extra"]

    res4 = ex04_deletion_vectors_e_liquid_clustering.demonstrar_dv_e_liquid_clustering(
        spark_delta, caminho_csv=csv_sint, pasta_base=tmp_path / "ex04"
    )
    assert res4["n_apos_delete"] < res4["n_inicial"]
    assert res4["n_apos_reorg"] == res4["n_apos_delete"]
    assert res4["lc_colunas_inicial"] == ["DT_COMPTC", "CNPJ_FUNDO_CLASSE"]
    assert res4["lc_colunas_alteradas"] == ["CNPJ_FUNDO_CLASSE"]

    res5 = ex05_quebre_e_desconfie_da_ia.executar_quebras_e_armadilhas_ia(
        spark_delta, caminho_csv=csv_sint, pasta_base=tmp_path / "ex05"
    )
    assert res5["count_v0_pos_vacuum_metadados"] == res5["esperado_n"]
    assert "FAILED_READ_FILE" in res5["erro_time_travel_pos_vacuum"]
    assert res5["ia_append_n"] == 2 * res5["esperado_n"]
    assert res5["auditado_merge_n"] == res5["esperado_n"]
    assert res5["erro_partition_cluster"] != ""


@PULAR_DELTA
def test_verde_gravar_e_auditar_versoes_delta(spark_delta, modulo_alvo, tmp_path: Path) -> None:
    mod, arq = modulo_alvo
    df_v0 = spark_delta.createDataFrame(
        [("00.000.000/0001-01", 100.0), ("00.000.000/0001-02", 200.0)],
        ["CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ"],
    )
    df_v1 = spark_delta.createDataFrame(
        [("00.000.000/0001-03", 300.0)],
        ["CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ"],
    )
    res = chamar_exercicio(
        mod.gravar_e_auditar_versoes_delta,
        "🟢 Aquecimento",
        arq,
        spark_delta,
        df_v0,
        df_v1,
        tmp_path / "delta_verde",
    )
    assert res == {"linhas_v0": 2, "linhas_v1": 3, "total_versoes": 2}


@PULAR_DELTA
def test_amarelo_executar_merge_idempotente(spark_delta, modulo_alvo, tmp_path: Path) -> None:
    mod, arq = modulo_alvo
    pasta = tmp_path / "delta_amarelo"
    df_inicial = spark_delta.createDataFrame(
        [("00.000.000/0001-01", 100.0), ("00.000.000/0001-02", 200.0)],
        ["CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ"],
    )
    df_inicial.write.format("delta").mode("overwrite").save(str(pasta))

    df_lote = spark_delta.createDataFrame(
        [("00.000.000/0001-02", 250.0), ("00.000.000/0001-03", 300.0)],
        ["CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ"],
    )
    res1 = chamar_exercicio(
        mod.executar_merge_idempotente,
        "🟡 Aplicação",
        arq,
        spark_delta,
        pasta,
        df_lote,
        "CNPJ_FUNDO_CLASSE",
    )
    res2 = chamar_exercicio(
        mod.executar_merge_idempotente,
        "🟡 Aplicação",
        arq,
        spark_delta,
        pasta,
        df_lote,
        "CNPJ_FUNDO_CLASSE",
    )
    assert res1["linhas_atuais"] == 3
    assert res2["linhas_atuais"] == 3
    assert res2["versao_mais_recente"] > res1["versao_mais_recente"]


@PULAR_DELTA
def test_vermelho_evoluir_schema_e_compactar(spark_delta, modulo_alvo, tmp_path: Path) -> None:
    mod, arq = modulo_alvo
    pasta = tmp_path / "delta_vermelho"
    for i in range(4):
        modo = "overwrite" if i == 0 else "append"
        spark_delta.createDataFrame(
            [(f"00.000.000/0001-0{i}", 100.0 + i)],
            ["CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ"],
        ).coalesce(1).write.format("delta").mode(modo).save(str(pasta))

    df_extra = spark_delta.createDataFrame(
        [("00.000.000/0001-99", 999.0, "PADRAO")],
        ["CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ", "PORTE_CLASSE"],
    ).coalesce(1)

    res = chamar_exercicio(
        mod.evoluir_schema_e_compactar,
        "🔴 Desafio",
        arq,
        spark_delta,
        pasta,
        df_extra,
    )
    assert "PORTE_CLASSE" in res["colunas"]
    assert res["linhas_totais"] == 5
    assert res["arquivos_ativos"] == 1
    assert res["removidos_no_optimize"] >= 4
