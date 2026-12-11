"""Testes automatizados para exemplos e exercicios do Capitulo 11."""

import os
from pathlib import Path
import sys

import pytest
from pyspark.testing import assertDataFrameEqual

from aprendendo_pyspark.escrita import (
    contar_linhas_parquet,
    gravar_parquet_verificado,
    verificar_contagem_linhas,
)
from aprendendo_pyspark.testes import carregar_alvo_exercicio, chamar_exercicio
from capitulos.cap11_formatos_e_fontes.exemplos import (
    ex01_formatos_csv_json_parquet_orc,
    ex02_modos_particionamento_e_arquivos,
    ex03_leitura_jdbc,
    ex04_quebre_small_files_e_modo,
    ex05_desconfie_da_ia,
)

PULAR_ESCRITA_WINDOWS = pytest.mark.skipif(
    sys.platform == "win32" and not os.environ.get("HADOOP_HOME"),
    reason=(
        "Gravacao em disco no Windows exige o Docker do livro: "
        'docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed '
        "uv run --no-sync pytest capitulos/cap11_formatos_e_fontes/tests -v"
    ),
)


@pytest.fixture(scope="module")
def modulo_alvo(usando_gabarito):
    return carregar_alvo_exercicio(
        "capitulos.cap11_formatos_e_fontes",
        "exercicios_cap11",
        "solucoes_cap11",
        usando_gabarito,
    )


def test_leitura_cvm_e_verificador_em_memoria(spark, tmp_path: Path) -> None:
    """Teste puro em memoria (roda tambem no Windows nativo)."""
    csv_mini = tmp_path / "mini_cvm.csv"
    csv_mini.write_text(
        "TP_FUNDO_CLASSE;CNPJ_FUNDO_CLASSE;ID_SUBCLASSE;DT_COMPTC;VL_TOTAL;VL_QUOTA;VL_PATRIM_LIQ;CAPTC_DIA;RESG_DIA;NR_COTST\n"
        "CLASSES - FIF;00.017.024/0001-53;;2026-11-30;1500000000.0;12.34;1490000000.0;1000.0;0.0;250\n",
        encoding="utf-8",
    )
    df = ex01_formatos_csv_json_parquet_orc.carregar_cvm_ou_amostra(spark, csv_mini)
    assert df.count() == 1
    assert "VL_PATRIM_LIQ" in df.columns

    verificar_contagem_linhas(10, 10, "teste_ok")
    with pytest.raises(RuntimeError, match="INTEGRIDADE"):
        verificar_contagem_linhas(10, 9, "teste_perda")


@PULAR_ESCRITA_WINDOWS
def test_cap11_exemplos_escrita_e_jdbc(spark, tmp_path: Path) -> None:
    df_direct = spark.range(0, 12)
    arqs_g, linhas_g = gravar_parquet_verificado(
        df_direct.repartition(3),
        tmp_path / "verif_direta",
        12,
        usar_staging_tmp=True,
        contexto="teste_staging",
    )
    assert arqs_g >= 1 and linhas_g == 12
    assert contar_linhas_parquet(tmp_path / "verif_direta")[1] == 12

    csv_sint = tmp_path / "cvm_sintetico.csv"
    linhas = [
        "TP_FUNDO_CLASSE;CNPJ_FUNDO_CLASSE;ID_SUBCLASSE;DT_COMPTC;VL_TOTAL;VL_QUOTA;VL_PATRIM_LIQ;CAPTC_DIA;RESG_DIA;NR_COTST"
    ]
    for i in range(600):
        cnpj = f"{i % 10:02d}.000.000/0001-{(i % 10):02d}"
        data = f"2026-11-{((i // 10) % 5) + 1:02d}"
        pl = 1_500_000_000.0 if i % 10 == 0 else 50_000_000.0
        linhas.append(f"CLASSES - FIF;{cnpj};;{data};{pl};1.5;{pl};100.0;50.0;100")
    csv_sint.write_text("\n".join(linhas) + "\n", encoding="utf-8")

    res1 = ex01_formatos_csv_json_parquet_orc.comparar_formatos_cvm(
        spark,
        caminho_csv=csv_sint,
        pasta_saida=tmp_path / "fmt",
        rodadas=1,
        coalescer_em=1,
    )
    assert res1["resultados_iguais"] is True
    assert "PushedFilters: [IsNotNull(VL_PATRIM_LIQ), GreaterThanOrEqual(VL_PATRIM_LIQ,1.0E9)]" in res1["plano_parquet"]
    assert res1["row_groups_padrao"]["total_row_groups"] >= 1
    assert res1["row_groups_ordenado"]["descartaveis_abaixo_limite"] >= 0

    modos = ex02_modos_particionamento_e_arquivos.demonstrar_modos_escrita(
        spark, pasta_base=tmp_path / "modos"
    )
    assert modos["apos_overwrite"] == 3
    assert modos["apos_ignore"] == 3
    assert modos["apos_append"] == 6
    assert modos["apos_segundo_overwrite"] == 3
    assert "PATH_ALREADY_EXISTS" in modos["erro_errorifexists"]

    part = ex02_modos_particionamento_e_arquivos.demonstrar_particionamento(
        spark, caminho_csv=csv_sint, pasta_base=tmp_path / "part"
    )
    assert part["layouts"]["coalesce_1"]["pastas_particao"] == 4
    assert "PartitionFilters:" in part["plano_partition_pruning"]

    jdbc_res = ex03_leitura_jdbc.demonstrar_jdbc_derby(
        spark, pasta_banco=tmp_path / "derby_db", caminho_json=tmp_path / "ausente.json"
    )
    assert jdbc_res["total_gravado"] == 6
    assert len(jdbc_res["particoes_simples"]) == 1
    assert len(jdbc_res["particoes_paralelas"]) >= 2
    assert jdbc_res["total_sp"] == 1
    assert "PushedFilters:" in jdbc_res["plano_jdbc_sp"]

    quebra = ex04_quebre_small_files_e_modo.demonstrar_quebras_escrita(
        spark,
        caminho_csv=csv_sint,
        pasta_base=tmp_path / "quebras",
        rodadas=1,
        medir_disco_conteiner=True,
    )
    assert "PATH_ALREADY_EXISTS" in quebra["erro_modo_padrao"]
    assert quebra["fragmentado"]["arquivos"] == 200
    assert quebra["compactado"]["arquivos"] == 1
    assert quebra["totais_identicos"] is True
    assert quebra["bench_disco_conteiner"] is not None

    ia = ex05_desconfie_da_ia.comparar_ia_partitionby(
        spark,
        caminho_csv=csv_sint,
        pasta_base=tmp_path / "ia",
        qtd_cnpjs=10,
        rodadas=1,
        medir_disco_conteiner=True,
    )
    assert ia["layout_ia"]["pastas"] == 10
    assert ia["layout_auditado"]["pastas"] == 4
    assert ia["totais_identicos"] is True
    assert ia["bench_disco_conteiner"] is not None


@PULAR_ESCRITA_WINDOWS
def test_verde_salvar_e_ler_parquet_com_poda(spark, modulo_alvo, tmp_path: Path) -> None:
    mod, arq = modulo_alvo
    df_in = spark.createDataFrame(
        [
            ("00.000.000/0001-01", 2_000_000_000.0, "2026-11-30"),
            ("00.000.000/0001-02", 400_000_000.0, "2026-11-30"),
            ("00.000.000/0001-03", 1_100_000_000.0, "2026-11-30"),
        ],
        ["CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ", "DT_COMPTC"],
    )
    df_obtido, plano = chamar_exercicio(
        mod.salvar_e_ler_parquet_com_poda,
        "🟢 Aquecimento",
        arq,
        spark,
        df_in,
        tmp_path / "parquet_verde",
        1_000_000_000.0,
    )
    df_esperado = spark.createDataFrame(
        [
            ("00.000.000/0001-01", 2_000_000_000.0),
            ("00.000.000/0001-03", 1_100_000_000.0),
        ],
        schema="CNPJ_FUNDO_CLASSE STRING, VL_PATRIM_LIQ DOUBLE",
    )
    assertDataFrameEqual(df_obtido, df_esperado)
    assert "PushedFilters:" in plano
    assert "DT_COMPTC" not in plano.split("ReadSchema:")[-1]


@PULAR_ESCRITA_WINDOWS
def test_amarelo_gravar_particionado_controlado(spark, modulo_alvo, tmp_path: Path) -> None:
    mod, arq = modulo_alvo
    df_in = spark.range(0, 12).selectExpr(
        "CASE WHEN id < 7 THEN '2026-11-28' ELSE '2026-11-29' END AS DT_COMPTC",
        "id AS seq",
    )
    res = chamar_exercicio(
        mod.gravar_particionado_controlado,
        "🟡 Aplicação",
        arq,
        df_in,
        tmp_path / "part_amarelo",
        "DT_COMPTC",
        4,
    )
    assert res["pastas_particao"] == 2
    assert res["arquivos_parquet"] == 4


@PULAR_ESCRITA_WINDOWS
def test_vermelho_diagnosticar_e_compactar_small_files(spark, modulo_alvo, tmp_path: Path) -> None:
    mod, arq = modulo_alvo
    origem = tmp_path / "frag_origem"
    destino = tmp_path / "comp_destino"
    spark.range(0, 100).repartition(10).write.mode("overwrite").parquet(str(origem))

    res = chamar_exercicio(
        mod.diagnosticar_e_compactar_small_files,
        "🔴 Desafio",
        arq,
        spark,
        origem,
        destino,
        1,
    )
    assert res["arquivos_antes"] >= 5
    assert res["arquivos_depois"] == 1
    assert res["linhas_antes"] == 100
    assert res["linhas_depois"] == 100
    assert res["kb_medio_depois"] >= res["kb_medio_antes"]
