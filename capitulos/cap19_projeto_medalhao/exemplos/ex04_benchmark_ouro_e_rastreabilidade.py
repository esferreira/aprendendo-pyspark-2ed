"""Exemplo 4 do Cap. 19: Persistencia Parquet em disco, PartitionFilters e benchmark Bronze vs Ouro."""

from __future__ import annotations

from contextlib import redirect_stdout
import io
from pathlib import Path
import shutil
import statistics
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap19_projeto_medalhao.exemplos._medalhao_core import (
    agregar_ouro_faturamento,
    deduplicar_pedidos_recentes,
    gerar_dimensao_clientes,
    gerar_lote_bruto_sujo,
    ingerir_bronze,
    refinar_prata_e_quarentena,
)


def executar_benchmark_ouro_em_disco(
    spark: SparkSession,
    pasta_base: Path,
    n_base: int = 40_000,
) -> dict[str, object]:
    """Grava camadas em Parquet e mede leitura direta da Ouro vs recomputacao a partir da Bronze."""
    if pasta_base.exists():
        shutil.rmtree(pasta_base)
    pasta_base.mkdir(parents=True, exist_ok=True)

    path_bronze = pasta_base / "bronze"
    path_prata = pasta_base / "prata"
    path_quarentena = pasta_base / "quarentena"
    path_ouro = pasta_base / "ouro"
    path_clientes = pasta_base / "dim_clientes"

    df_clientes = gerar_dimensao_clientes(spark)
    df_clientes.write.mode("overwrite").parquet(str(path_clientes))

    df_bronze = ingerir_bronze(
        gerar_lote_bruto_sujo(spark, n_base=n_base, lote_id="2026-06", particoes=4),
        lote_id="2026-06",
    )
    df_bronze.write.mode("overwrite").partitionBy("_lote_id").parquet(str(path_bronze))

    df_dedup = deduplicar_pedidos_recentes(spark.read.parquet(str(path_bronze)))
    df_prata, df_quarentena = refinar_prata_e_quarentena(df_dedup, spark.read.parquet(str(path_clientes)))
    df_prata.write.mode("overwrite").partitionBy("ano_mes").parquet(str(path_prata))
    df_quarentena.write.mode("overwrite").partitionBy("_lote_id").parquet(str(path_quarentena))

    df_ouro = agregar_ouro_faturamento(spark.read.parquet(str(path_prata)))
    df_ouro.write.mode("overwrite").partitionBy("ano_mes").parquet(str(path_ouro))

    # Inspeciona poda de particao e ReadSchema na leitura filtrada de 2026-06 na camada Ouro
    df_consulta_ouro = (
        spark.read.parquet(str(path_ouro))
        .filter(F.col("ano_mes") == "2026-06")
        .select("regiao", "categoria", "receita_bruta")
        .orderBy("regiao", "categoria")
    )
    buf_plan = io.StringIO()
    with redirect_stdout(buf_plan):
        df_consulta_ouro.explain("formatted")
    plano_ouro = buf_plan.getvalue()

    def _ler_reprocessando_bronze() -> list[tuple[str, str, float]]:
        b = spark.read.parquet(str(path_bronze))
        c = spark.read.parquet(str(path_clientes))
        p, _ = refinar_prata_e_quarentena(deduplicar_pedidos_recentes(b), c)
        o = (
            agregar_ouro_faturamento(p)
            .filter(F.col("ano_mes") == "2026-06")
            .select("regiao", "categoria", "receita_bruta")
            .orderBy("regiao", "categoria")
        )
        return [(str(r["regiao"]), str(r["categoria"]), float(r["receita_bruta"])) for r in o.collect()]

    def _ler_direto_ouro() -> list[tuple[str, str, float]]:
        rows = (
            spark.read.parquet(str(path_ouro))
            .filter(F.col("ano_mes") == "2026-06")
            .select("regiao", "categoria", "receita_bruta")
            .orderBy("regiao", "categoria")
            .collect()
        )
        return [(str(r["regiao"]), str(r["categoria"]), float(r["receita_bruta"])) for r in rows]

    # Warm-up fora do cronometro
    ref_b = _ler_reprocessando_bronze()
    ref_o = _ler_direto_ouro()
    assert ref_b == ref_o

    t_bronze: list[float] = []
    t_ouro: list[float] = []
    for rodada in range(3):
        if rodada % 2 == 0:
            t0 = time.perf_counter()
            _ler_reprocessando_bronze()
            t_bronze.append(time.perf_counter() - t0)
            t1 = time.perf_counter()
            _ler_direto_ouro()
            t_ouro.append(time.perf_counter() - t1)
        else:
            t1 = time.perf_counter()
            _ler_direto_ouro()
            t_ouro.append(time.perf_counter() - t1)
            t0 = time.perf_counter()
            _ler_reprocessando_bronze()
            t_bronze.append(time.perf_counter() - t0)

    med_b = round(float(statistics.median(t_bronze)), 4)
    med_o = round(float(statistics.median(t_ouro)), 4)
    ganho = round(med_b / max(med_o, 1e-6), 1)

    return {
        "resultados_identicos": ref_b == ref_o,
        "linhas_2026_06": len(ref_o),
        "tem_partition_filters": "PartitionFilters" in plano_ouro,
        "trecho_plano_ouro": "\n".join(plano_ouro.splitlines()[:14]),
        "mediana_reprocessar_bronze_s": med_b,
        "mediana_leitura_ouro_s": med_o,
        "ganho_ouro_x": ganho,
    }


def main() -> None:
    pasta = RAIZ_REPO / "saidas" / "cap19"
    spark = criar_sessao("cap19_ex04_disco_benchmark", master="local[2]", particoes_shuffle=4)
    try:
        res = executar_benchmark_ouro_em_disco(spark, pasta)
        print(f"Resultados Bronze vs Ouro identicos? {res['resultados_identicos']} ({res['linhas_2026_06']} linhas em 2026-06)")
        print(f"PartitionFilters no Scan Parquet Ouro? {res['tem_partition_filters']}")
        print(res["trecho_plano_ouro"])
        print(f"Mediana reprocessar Bronze : {res['mediana_reprocessar_bronze_s']:.4f} s")
        print(f"Mediana ler Ouro materializ: {res['mediana_leitura_ouro_s']:.4f} s")
        print(f"Ganho da camada Ouro       : {res['ganho_ouro_x']}x mais rapido")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
