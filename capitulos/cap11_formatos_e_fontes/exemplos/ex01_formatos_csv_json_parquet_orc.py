"""Exemplo 1 do Cap. 11: comparacao entre CSV, JSON, Parquet (Snappy/Zstd) e ORC + poda."""

from pathlib import Path
import shutil
import statistics
import time

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
import pyspark.sql.types as T

from aprendendo_pyspark.diagnostico import plano_fisico
from aprendendo_pyspark.sessao import criar_sessao

RAIZ_REPO = Path(__file__).resolve().parents[3]
ARQ_CVM_NOV = RAIZ_REPO / "dados" / "abertos" / "cvm_fundos" / "inf_diario_fi_202611.csv"
PASTA_SAIDA_PADRAO = Path("saidas/cap11/formatos")

ESQUEMA_CVM = T.StructType(
    [
        T.StructField("TP_FUNDO_CLASSE", T.StringType(), True),
        T.StructField("CNPJ_FUNDO_CLASSE", T.StringType(), True),
        T.StructField("ID_SUBCLASSE", T.StringType(), True),
        T.StructField("DT_COMPTC", T.DateType(), True),
        T.StructField("VL_TOTAL", T.DoubleType(), True),
        T.StructField("VL_QUOTA", T.DoubleType(), True),
        T.StructField("VL_PATRIM_LIQ", T.DoubleType(), True),
        T.StructField("CAPTC_DIA", T.DoubleType(), True),
        T.StructField("RESG_DIA", T.DoubleType(), True),
        T.StructField("NR_COTST", T.LongType(), True),
    ]
)


def carregar_cvm_ou_amostra(
    spark: SparkSession, caminho: Path | str | None = None
) -> DataFrame:
    """Carrega o CSV mensal real da CVM ou gera massa deterministica se ausente no CI."""
    alvo = Path(caminho) if caminho is not None else ARQ_CVM_NOV
    if alvo.exists():
        return (
            spark.read.option("header", True)
            .option("sep", ";")
            .schema(ESQUEMA_CVM)
            .csv(str(alvo))
        )

    return spark.range(0, 20_000).select(
        F.lit("CLASSES - FIF").alias("TP_FUNDO_CLASSE"),
        F.format_string("%02d.123.456/0001-%02d", F.col("id") % 50, F.col("id") % 99).alias(
            "CNPJ_FUNDO_CLASSE"
        ),
        F.lit(None).cast("string").alias("ID_SUBCLASSE"),
        F.date_add(F.lit("2026-11-01").cast("date"), (F.col("id") % 5).cast("int")).alias(
            "DT_COMPTC"
        ),
        ((F.col("id") % 500 + 1) * 5_000_000.0).alias("VL_TOTAL"),
        F.lit(1.2345).alias("VL_QUOTA"),
        ((F.col("id") % 500 + 1) * 5_000_000.0).alias("VL_PATRIM_LIQ"),
        ((F.col("id") % 200) * 1000.0).alias("CAPTC_DIA"),
        ((F.col("id") % 150) * 900.0).alias("RESG_DIA"),
        (F.col("id") % 1000 + 10).cast("long").alias("NR_COTST"),
    )


def medir_arquivos_dados(pasta: Path) -> dict[str, float | int]:
    """Conta arquivos reais de dados (ignora .crc e _SUCCESS) e calcula tamanho em MB."""
    arquivos = [
        p
        for p in pasta.rglob("*")
        if p.is_file() and p.name != "_SUCCESS" and not p.name.endswith(".crc")
    ]
    total_bytes = sum(p.stat().st_size for p in arquivos)
    return {
        "arquivos": len(arquivos),
        "bytes": total_bytes,
        "mb": round(total_bytes / (1024 * 1024), 2),
    }


def comparar_formatos_cvm(
    spark: SparkSession,
    caminho_csv: Path | str | None = None,
    pasta_saida: Path | str = PASTA_SAIDA_PADRAO,
    rodadas: int = 3,
    coalescer_em: int = 2,
) -> dict[str, object]:
    """Grava os mesmos dados em 5 formatos e compara tamanho em disco e leitura seletiva."""
    raiz = Path(pasta_saida)
    if raiz.exists():
        shutil.rmtree(raiz)
    raiz.mkdir(parents=True, exist_ok=True)

    df_origem = carregar_cvm_ou_amostra(spark, caminho_csv)
    total_linhas = df_origem.count()
    df_saida = df_origem.coalesce(coalescer_em)

    destinos = {
        "csv": raiz / "csv",
        "json": raiz / "json",
        "parquet_snappy": raiz / "parquet_snappy",
        "parquet_zstd": raiz / "parquet_zstd",
        "orc_snappy": raiz / "orc_snappy",
    }

    tempos_escrita: dict[str, float] = {}

    t0 = time.perf_counter()
    df_saida.write.mode("overwrite").option("header", True).option("sep", ";").csv(
        str(destinos["csv"])
    )
    tempos_escrita["csv"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    df_saida.write.mode("overwrite").json(str(destinos["json"]))
    tempos_escrita["json"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    df_saida.write.mode("overwrite").option("compression", "snappy").parquet(
        str(destinos["parquet_snappy"])
    )
    tempos_escrita["parquet_snappy"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    df_saida.write.mode("overwrite").option("compression", "zstd").parquet(
        str(destinos["parquet_zstd"])
    )
    tempos_escrita["parquet_zstd"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    df_saida.write.mode("overwrite").option("compression", "snappy").orc(
        str(destinos["orc_snappy"])
    )
    tempos_escrita["orc_snappy"] = round(time.perf_counter() - t0, 3)

    metricas_disco = {nome: medir_arquivos_dados(p) for nome, p in destinos.items()}

    def _consulta_csv() -> DataFrame:
        return (
            spark.read.option("header", True)
            .option("sep", ";")
            .schema(ESQUEMA_CVM)
            .csv(str(destinos["csv"]))
            .select("CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ")
            .filter(F.col("VL_PATRIM_LIQ") >= 1_000_000_000.0)
        )

    def _consulta_parquet() -> DataFrame:
        return (
            spark.read.parquet(str(destinos["parquet_snappy"]))
            .select("CNPJ_FUNDO_CLASSE", "VL_PATRIM_LIQ")
            .filter(F.col("VL_PATRIM_LIQ") >= 1_000_000_000.0)
        )

    plano_csv = plano_fisico(_consulta_csv())
    plano_parquet = plano_fisico(_consulta_parquet())

    tempos_csv: list[float] = []
    tempos_parquet: list[float] = []
    resumo_csv = (0, 0.0)
    resumo_parquet = (0, 0.0)

    for _ in range(rodadas):
        t0 = time.perf_counter()
        row_csv = _consulta_csv().agg(
            F.count("*").alias("n"), F.sum("VL_PATRIM_LIQ").alias("soma")
        ).collect()[0]
        tempos_csv.append(round(time.perf_counter() - t0, 3))
        resumo_csv = (int(row_csv["n"]), round(float(row_csv["soma"] or 0.0), 2))

        t0 = time.perf_counter()
        row_pq = _consulta_parquet().agg(
            F.count("*").alias("n"), F.sum("VL_PATRIM_LIQ").alias("soma")
        ).collect()[0]
        tempos_parquet.append(round(time.perf_counter() - t0, 3))
        resumo_parquet = (int(row_pq["n"]), round(float(row_pq["soma"] or 0.0), 2))

    return {
        "total_linhas": total_linhas,
        "tempos_escrita": tempos_escrita,
        "metricas_disco": metricas_disco,
        "plano_csv": plano_csv,
        "plano_parquet": plano_parquet,
        "tempos_leitura_csv": tempos_csv,
        "tempos_leitura_parquet": tempos_parquet,
        "mediana_csv_s": round(statistics.median(tempos_csv), 3),
        "mediana_parquet_s": round(statistics.median(tempos_parquet), 3),
        "resultados_iguais": resumo_csv == resumo_parquet,
        "resumo_consulta": resumo_parquet,
    }


def main() -> None:
    spark = criar_sessao("cap11_ex01_formatos", master="local[2]", particoes_shuffle=4)
    try:
        res = comparar_formatos_cvm(spark)
        print(f"Total de linhas gravadas por formato: {res['total_linhas']}")
        print("\n--- Tamanho em disco e tempo de escrita (2 arquivos por formato) ---")
        for fmt, info in res["metricas_disco"].items():
            t_esc = res["tempos_escrita"][fmt]
            print(
                f"{fmt:<15} | arquivos={info['arquivos']} | "
                f"tamanho={info['mb']:.2f} MB | escrita={t_esc:.3f} s"
            )
        print("\n--- Consulta seletiva (2 colunas + VL_PATRIM_LIQ >= 1B) ---")
        print(f"Resultados iguais: {res['resultados_iguais']} | resumo={res['resumo_consulta']}")
        print(
            f"Leitura CSV (rodadas): {res['tempos_leitura_csv']} -> mediana {res['mediana_csv_s']:.3f} s"
        )
        print(
            f"Leitura Parquet (rodadas): {res['tempos_leitura_parquet']} -> mediana {res['mediana_parquet_s']:.3f} s"
        )
        print("\nPlano fisico CSV:")
        print(res["plano_csv"])
        print("\nPlano fisico Parquet (Batched, ReadSchema com 2 cols e PushedFilters):")
        print(res["plano_parquet"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
