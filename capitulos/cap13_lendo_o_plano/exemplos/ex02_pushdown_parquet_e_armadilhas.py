"""Exemplo 2 do Cap. 13: Poda de particoes, PushedFilters em Parquet e armadilhas que os quebram."""

from __future__ import annotations

from pathlib import Path
import shutil
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.escrita import gravar_parquet_verificado
from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap13_lendo_o_plano.exemplos._comum_cap13 import (
    capturar_plano,
    carregar_cvm_cap13,
)

PASTA_BASE_PADRAO = Path("saidas/cap13/cvm_parquet_part")


def _extrair_linha_filescan(plano: str) -> str:
    for linha in plano.splitlines():
        if "PartitionFilters:" in linha or "Location:" in linha or "Scan parquet" in linha:
            if "PartitionFilters:" in linha:
                return linha.strip()
    return plano.strip()


def comparar_pushdown_parquet(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    pasta_base: Path | str = PASTA_BASE_PADRAO,
) -> dict[str, object]:
    """Grava recorte particionado por DT_COMPTC e compara 3 consultas no FileScan parquet."""
    raiz = Path(pasta_base)
    if raiz.exists():
        shutil.rmtree(raiz)

    df_cvm = carregar_cvm_cap13(spark, caminho_csv)
    datas = [
        r["DT_COMPTC"]
        for r in df_cvm.select("DT_COMPTC").distinct().orderBy("DT_COMPTC").limit(4).collect()
    ]
    data_alvo = datas[-1]
    data_alvo_str = str(data_alvo)

    df_recorte = (
        df_cvm.filter(F.col("DT_COMPTC").isin(datas))
        .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "NR_COTST")
        .cache()
    )
    esperadas = df_recorte.count()
    gravar_parquet_verificado(
        df_recorte.repartition(1, "DT_COMPTC"),
        raiz,
        esperadas,
        partition_by="DT_COMPTC",
        spark_validacao=spark,
        contexto="cap13_ex02_parquet",
    )
    df_recorte.unpersist()

    df_disk = spark.read.parquet(str(raiz))

    # 1. Filtro limpo: ativa PartitionFilters e PushedFilters + ReadSchema minimo
    q_limpo = df_disk.filter(
        (F.col("DT_COMPTC") == F.lit(data_alvo_str).cast("date"))
        & (F.col("VL_PATRIM_LIQ") >= F.lit(1_000_000_000.0))
    ).select("CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ")

    # 2. Combinar particao com OR sobre coluna de dados: derruba PartitionFilters -> []!
    q_quebra_part = df_disk.filter(
        (F.col("DT_COMPTC") == F.lit(data_alvo_str).cast("date"))
        | (F.col("VL_PATRIM_LIQ") >= F.lit(1_000_000_000.0))
    ).select("CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ")

    # 3. Expressao aritmetica na coluna Parquet: remove GreaterThanOrEqual de PushedFilters!
    q_quebra_push = df_disk.filter(
        (F.col("DT_COMPTC") == F.lit(data_alvo_str).cast("date"))
        & ((F.col("VL_PATRIM_LIQ") + F.lit(0.01)) >= F.lit(1_000_000_000.01))
    ).select("CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ")

    plano_limpo = capturar_plano(q_limpo, mode="simple")
    plano_quebra_part = capturar_plano(q_quebra_part, mode="simple")
    plano_quebra_push = capturar_plano(q_quebra_push, mode="simple")

    res_limpo = q_limpo.agg(F.count("*"), F.round(F.sum("VL_PATRIM_LIQ"), 2)).collect()[0]
    res_qpart = q_quebra_part.agg(F.count("*"), F.round(F.sum("VL_PATRIM_LIQ"), 2)).collect()[0]
    res_qpush = q_quebra_push.agg(F.count("*"), F.round(F.sum("VL_PATRIM_LIQ"), 2)).collect()[0]

    return {
        "data_alvo": data_alvo_str,
        "linhas_gravadas": esperadas,
        "plano_limpo": plano_limpo,
        "plano_quebra_part": plano_quebra_part,
        "plano_quebra_push": plano_quebra_push,
        "scan_limpo": _extrair_linha_filescan(plano_limpo),
        "scan_quebra_part": _extrair_linha_filescan(plano_quebra_part),
        "scan_quebra_push": _extrair_linha_filescan(plano_quebra_push),
        "contagem_limpo": int(res_limpo[0]),
        "contagem_or": int(res_qpart[0]),
        "contagem_quebra_push": int(res_qpush[0]),
        "limpo_igual_push": int(res_limpo[0]) == int(res_qpush[0])
        and float(res_limpo[1] or 0.0) == float(res_qpush[1] or 0.0),
    }


def main() -> None:
    spark = criar_sessao(
        "cap13_ex02_parquet", master="local[2]", particoes_shuffle=4, memoria_driver="512m"
    )
    try:
        res = comparar_pushdown_parquet(spark)
        print(f"Recorte gravado ({res['linhas_gravadas']} linhas) | data_alvo={res['data_alvo']}")
        print(
            f"Linhas (limpo vs expressao)=({res['contagem_limpo']}, {res['contagem_quebra_push']}) "
            f"| Iguais={res['limpo_igual_push']} | Linhas (OR)={res['contagem_or']}\n"
        )
        print("1) Filtro limpo (PartitionFilters + PushedFilters + ReadSchema):")
        print("   " + res["scan_limpo"])
        print("\n2) Quebrando PartitionFilters com OR em coluna de dados:")
        print("   " + res["scan_quebra_part"])
        print("\n3) Quebrando PushedFilters de faixa com expressao (VL_PATRIM_LIQ + 0.01):")
        print("   " + res["scan_quebra_push"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
