"""Exemplo 1 do Cap. 18: pandas API on Spark (pyspark.pandas) e custo do indice distribuido."""

from __future__ import annotations

import io
from contextlib import redirect_stdout
from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

import pyspark.pandas as ps
from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap18_pandas_api_e_mllib.exemplos._comum_cap18 import (
    gerar_transacoes_clientes,
    medir_mediana_alternada,
)


def demonstrar_indice_pandas_api(spark: SparkSession, n_linhas: int = 100_000) -> dict[str, object]:
    """Compara PySpark DataFrame API vs pyspark.pandas nos 3 tipos de indice distribuido."""
    opcoes_padrao = {
        "default_index_type": str(ps.get_option("compute.default_index_type")),
        "ops_on_diff_frames": bool(ps.get_option("compute.ops_on_diff_frames")),
        "ansi_mode_support": bool(ps.get_option("compute.ansi_mode_support")),
        "shortcut_limit": int(ps.get_option("compute.shortcut_limit")),
    }

    df_spark = gerar_transacoes_clientes(spark, n_linhas=n_linhas, n_clientes=2_000, particoes=4)

    # Materializa dados sinteticos em cache apenas para isolar o custo do indice vs geracao
    df_spark.cache().count()
    try:
        # Inspeciona o plano fisico gerado por default_index_type='sequence' antes de agregar
        with ps.option_context("compute.default_index_type", "sequence"):
            ps_seq = df_spark.pandas_api()
            buf_plano = io.StringIO()
            with redirect_stdout(buf_plano):
                ps_seq.to_spark(index_col="idx").explain("formatted")
            plano_sequence = buf_plano.getvalue()
        tem_window_sem_particao = "Window" in plano_sequence and (
            "SinglePartition" in plano_sequence or "WindowGroupLimit" in plano_sequence or "Window [" in plano_sequence
        )

        # Inspeciona o plano fisico de ops_on_diff_frames=True somando series de dois DataFrames
        df_a = spark.range(0, 1_000, 1, numPartitions=4).selectExpr("id", "cast(id * 2 as double) as x")
        df_b = spark.range(0, 1_000, 1, numPartitions=4).selectExpr("id", "cast(id + 5 as double) as y")
        with ps.option_context("compute.ops_on_diff_frames", True, "compute.default_index_type", "distributed-sequence"):
            s_diff = df_a.pandas_api()["x"] - df_b.pandas_api()["y"]
            buf_join = io.StringIO()
            with redirect_stdout(buf_join):
                s_diff.to_frame("diff").to_spark().explain("formatted")
            plano_join = buf_join.getvalue()
        tem_join_ops_diff = "Join" in plano_join

        def _rodar_pyspark_puro() -> dict[str, float]:
            linhas = (
                df_spark.groupBy("segmento")
                .agg(F.round(F.avg("valor"), 2).alias("media_valor"))
                .orderBy("segmento")
                .collect()
            )
            return {str(r["segmento"]): float(r["media_valor"]) for r in linhas}

        def _fazer_runner_ps(index_type: str):
            def _rodar() -> dict[str, float]:
                with ps.option_context("compute.default_index_type", index_type):
                    psdf = df_spark.pandas_api()
                    # Incluimos reset_index()/operacao de indice para exercitar a indexacao escolhida
                    agrupado = (
                        psdf.assign(indice_ativo=psdf.index)
                        .groupby("segmento")["valor"]
                        .mean()
                        .round(2)
                        .sort_index()
                        .to_pandas()
                    )
                return {str(k): float(v) for k, v in agrupado.items()}

            return _rodar

        medianas, resultados = medir_mediana_alternada(
            [
                ("pyspark_puro", _rodar_pyspark_puro),
                ("ps_distributed", _fazer_runner_ps("distributed")),
                ("ps_distributed_sequence", _fazer_runner_ps("distributed-sequence")),
                ("ps_sequence", _fazer_runner_ps("sequence")),
            ],
            rodadas=3,
            aquecer=True,
        )
    finally:
        df_spark.unpersist()

    medias_ref = resultados["pyspark_puro"]
    valores_equivalentes = all(
        resultados[k] == medias_ref
        for k in ("ps_distributed", "ps_distributed_sequence", "ps_sequence")
    )

    return {
        "opcoes_padrao": opcoes_padrao,
        "n_linhas": n_linhas,
        "tem_window_em_sequence": tem_window_sem_particao,
        "trecho_plano_sequence": "\n".join(plano_sequence.splitlines()[:10]),
        "tem_join_em_ops_diff_frames": tem_join_ops_diff,
        "trecho_plano_join": "\n".join(plano_join.splitlines()[:17]),
        "medianas_s": medianas,
        "medias_segmento": medias_ref,
        "valores_equivalentes": valores_equivalentes,
    }


def main() -> None:
    spark = criar_sessao("cap18_ex01_pandas_api", master="local[2]", particoes_shuffle=4)
    try:
        res = demonstrar_indice_pandas_api(spark)
        print("Opcoes padrao do pyspark.pandas no Spark 4.3.0:")
        for k, v in res["opcoes_padrao"].items():
            print(f"  {k}: {v}")
        print(f"Plano 'sequence' contem Window distribuida global? {res['tem_window_em_sequence']}")
        print(res["trecho_plano_sequence"])
        print(f"Plano 'ops_on_diff_frames=True' contem Join por indice? {res['tem_join_em_ops_diff_frames']}")
        print(res["trecho_plano_join"])
        print("Medianas medidas (100.000 linhas, 4 particoes, warm-up + 3 rodadas alternadas):")
        for k, seg in res["medianas_s"].items():
            print(f"  {k:24s}: {seg:.4f} s")
        print(f"Medias equivalentes nos 4 modos? {res['valores_equivalentes']} -> {res['medias_segmento']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
