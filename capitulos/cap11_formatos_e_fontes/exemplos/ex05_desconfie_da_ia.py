"""Exemplo 5 do Cap. 11 (Desconfie da IA): partitionBy em coluna de alta cardinalidade."""

from pathlib import Path
import shutil
import statistics
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap11_formatos_e_fontes.exemplos.ex01_formatos_csv_json_parquet_orc import (
    carregar_cvm_ou_amostra,
)

PASTA_IA_PADRAO = Path("saidas/cap11/ia_vs_auditado")


def comparar_ia_partitionby(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    pasta_base: Path | str = PASTA_IA_PADRAO,
    qtd_cnpjs: int = 60,
    rodadas: int = 3,
) -> dict[str, object]:
    """Compara partitionBy('CNPJ_FUNDO_CLASSE') gerado por IA vs partitionBy('DT_COMPTC')."""
    raiz = Path(pasta_base)
    if raiz.exists():
        shutil.rmtree(raiz)
    raiz.mkdir(parents=True, exist_ok=True)

    pasta_parquet_ex01 = Path("saidas/cap11/formatos/parquet_snappy")
    if caminho_csv is None and pasta_parquet_ex01.exists():
        df_base = spark.read.parquet(str(pasta_parquet_ex01))
    else:
        df_base = carregar_cvm_ou_amostra(spark, caminho_csv)

    df_cols = df_base.select(
        "CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_PATRIM_LIQ", "VL_QUOTA"
    )
    datas = [
        r["DT_COMPTC"]
        for r in df_cols.select("DT_COMPTC").distinct().orderBy("DT_COMPTC").limit(4).collect()
    ]
    data_alvo_dt = datas[-1]
    data_alvo = str(data_alvo_dt)
    cnpjs = [
        r["CNPJ_FUNDO_CLASSE"]
        for r in df_cols.filter(F.col("DT_COMPTC") == F.lit(data_alvo_dt))
        .select("CNPJ_FUNDO_CLASSE")
        .distinct()
        .orderBy("CNPJ_FUNDO_CLASSE")
        .limit(qtd_cnpjs)
        .collect()
    ]
    df_recorte = df_cols.filter(
        F.col("DT_COMPTC").isin(datas) & F.col("CNPJ_FUNDO_CLASSE").isin(cnpjs)
    )
    linhas_recorte = df_recorte.collect()
    df_amostra = spark.createDataFrame(linhas_recorte, schema=df_recorte.schema)

    pasta_ia = raiz / "ia_por_cnpj"
    pasta_auditada = raiz / "auditado_por_data"

    t0 = time.perf_counter()
    df_amostra.repartition(2).write.mode("overwrite").partitionBy(
        "CNPJ_FUNDO_CLASSE"
    ).parquet(str(pasta_ia))
    escrita_ia_s = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    df_amostra.repartition(1, "DT_COMPTC").write.mode("overwrite").partitionBy(
        "DT_COMPTC"
    ).parquet(str(pasta_auditada))
    escrita_auditada_s = round(time.perf_counter() - t0, 3)

    def _resumo_dir(pasta: Path) -> dict[str, float | int]:
        pastas = [p for p in pasta.iterdir() if p.is_dir()]
        arqs = [p for p in pasta.rglob("*.parquet") if p.is_file()]
        total_kb = sum(p.stat().st_size for p in arqs) / 1024
        media_kb = (total_kb / len(arqs)) if arqs else 0.0
        return {
            "pastas": len(pastas),
            "arquivos_parquet": len(arqs),
            "kb_medio": round(media_kb, 1),
        }

    resumo_ia = _resumo_dir(pasta_ia)
    resumo_auditado = _resumo_dir(pasta_auditada)

    tempos_ia: list[float] = []
    tempos_aud: list[float] = []
    totais_iguais = True
    n_ia_ult = 0
    n_aud_ult = 0
    for _ in range(rodadas):
        t0 = time.perf_counter()
        r_ia = (
            spark.read.parquet(str(pasta_ia))
            .filter(F.col("DT_COMPTC") == F.lit(data_alvo).cast("date"))
            .agg(F.count("*").alias("n"), F.sum("VL_PATRIM_LIQ").alias("soma"))
            .collect()[0]
        )
        tempos_ia.append(round(time.perf_counter() - t0, 3))

        t0 = time.perf_counter()
        r_aud = (
            spark.read.parquet(str(pasta_auditada))
            .filter(F.col("DT_COMPTC") == F.lit(data_alvo).cast("date"))
            .agg(F.count("*").alias("n"), F.sum("VL_PATRIM_LIQ").alias("soma"))
            .collect()[0]
        )
        tempos_aud.append(round(time.perf_counter() - t0, 3))
        n_ia_ult = int(r_ia["n"])
        n_aud_ult = int(r_aud["n"])
        if n_ia_ult != n_aud_ult:
            totais_iguais = False

    return {
        "cnpjs_na_amostra": len(cnpjs),
        "data_alvo": data_alvo,
        "escrita_ia_s": escrita_ia_s,
        "escrita_auditada_s": escrita_auditada_s,
        "layout_ia": resumo_ia,
        "layout_auditado": resumo_auditado,
        "tempos_leitura_ia": tempos_ia,
        "tempos_leitura_auditada": tempos_aud,
        "mediana_ia_s": round(statistics.median(tempos_ia), 3),
        "mediana_auditada_s": round(statistics.median(tempos_aud), 3),
        "linhas_ia": n_ia_ult,
        "linhas_auditada": n_aud_ult,
        "totais_iguais": totais_iguais,
    }


def main() -> None:
    spark = criar_sessao(
        "cap11_ex05_ia", master="local[2]", particoes_shuffle=4, memoria_driver="512m"
    )
    try:
        res = comparar_ia_partitionby(spark)
        print(f"Amostra controlada com {res['cnpjs_na_amostra']} CNPJs (consulta em DT_COMPTC={res['data_alvo']}):")
        print(f"IA (partitionBy CNPJ)       -> escrita={res['escrita_ia_s']:.3f} s | {res['layout_ia']}")
        print(
            f"Auditado (partitionBy DATA) -> escrita={res['escrita_auditada_s']:.3f} s | {res['layout_auditado']}"
        )
        print(
            f"Consulta por data IA      : {res['tempos_leitura_ia']} -> mediana {res['mediana_ia_s']:.3f} s"
        )
        print(
            f"Consulta por data Auditada: {res['tempos_leitura_auditada']} -> mediana {res['mediana_auditada_s']:.3f} s"
        )
        print(
            f"Totais identicos: {res['totais_iguais']} "
            f"(ia={res['linhas_ia']}, auditada={res['linhas_auditada']})"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
