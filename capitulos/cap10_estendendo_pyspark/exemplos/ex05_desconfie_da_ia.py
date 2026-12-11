"""Exemplo 5 do Cap. 10: Desconfie da IA (@udf para limpar CNPJ e classificar porte vs nativo)."""

from pathlib import Path
import re
import statistics
import time

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
import pyspark.sql.types as T

from aprendendo_pyspark.diagnostico import plano_fisico
from aprendendo_pyspark.sessao import criar_sessao

ARQ_CVM_NOV = (
    Path(__file__).resolve().parents[3]
    / "dados"
    / "abertos"
    / "cvm_fundos"
    / "inf_diario_fi_202611.csv"
)


@F.udf(T.StringType())
def _udf_ia_limpar_cnpj(cnpj):
    if cnpj is None:
        return None
    return re.sub(r"\D", "", cnpj)


@F.udf(T.StringType())
def _udf_ia_porte(pl):
    if pl is None:
        return "DESCONHECIDO"
    if pl >= 1_000_000_000.0:
        return "GIGANTE"
    if pl >= 100_000_000.0:
        return "GRANDE"
    return "PADRAO"


def comparar_ia_udf_vs_nativo(
    spark: SparkSession, df_base: DataFrame | None = None, rodadas: int = 5
) -> dict[str, object]:
    """Compara codigo tipico de IA com duas @udf vs F.regexp_replace + F.when."""
    if df_base is None and ARQ_CVM_NOV.exists():
        df_src = (
            spark.read.option("header", True)
            .option("sep", ";")
            .csv(str(ARQ_CVM_NOV))
            .select(
                F.col("CNPJ_FUNDO_CLASSE").alias("cnpj"),
                F.col("VL_PATRIM_LIQ").cast("double").alias("pl"),
            )
        )
    elif df_base is not None:
        df_src = df_base
    else:
        df_src = spark.range(0, 30_000).select(
            F.lit("00.017.024/0001-53").alias("cnpj"),
            ((F.col("id") % 50) * 50_000_000.0).alias("pl"),
        )

    df_mem = df_src.repartition(4).cache()
    total = df_mem.count()

    def build_ia(d: DataFrame) -> DataFrame:
        return d.select(
            _udf_ia_limpar_cnpj("cnpj").alias("cnpj_limpo"),
            _udf_ia_porte("pl").alias("porte"),
        )

    def build_nativo(d: DataFrame) -> DataFrame:
        return d.select(
            F.regexp_replace(F.col("cnpj"), r"\D", "").alias("cnpj_limpo"),
            F.when(F.col("pl").isNull(), F.lit("DESCONHECIDO"))
            .when(F.col("pl") >= 1_000_000_000.0, F.lit("GIGANTE"))
            .when(F.col("pl") >= 100_000_000.0, F.lit("GRANDE"))
            .otherwise(F.lit("PADRAO"))
            .alias("porte"),
        )

    try:
        # Aquecimento e verificacao de equivalencia
        res_ia = build_ia(df_mem).groupBy("porte").count().orderBy("porte").collect()
        res_nat = build_nativo(df_mem).groupBy("porte").count().orderBy("porte").collect()
        iguais = [(r["porte"], r["count"]) for r in res_ia] == [
            (r["porte"], r["count"]) for r in res_nat
        ]

        tempos_ia: list[float] = []
        tempos_nat: list[float] = []
        for _ in range(rodadas):
            t0 = time.perf_counter()
            build_ia(df_mem).groupBy("porte").agg(F.max("cnpj_limpo")).collect()
            tempos_ia.append(time.perf_counter() - t0)

            t1 = time.perf_counter()
            build_nativo(df_mem).groupBy("porte").agg(F.max("cnpj_limpo")).collect()
            tempos_nat.append(time.perf_counter() - t1)
    finally:
        df_mem.unpersist()

    med_ia = statistics.median(tempos_ia)
    med_nat = statistics.median(tempos_nat)

    plano_ia = plano_fisico(build_ia(df_src), modo="simple")
    operador_ia = "ArrowEvalPython" if "ArrowEvalPython" in plano_ia else "BatchEvalPython"

    return {
        "total_linhas": total,
        "resultados_iguais": iguais,
        "operador_ia": operador_ia,
        "mediana_ia_udf": med_ia,
        "mediana_nativa": med_nat,
        "ganho_nativo": round(med_ia / med_nat, 2) if med_nat > 0 else 0.0,
        "plano_ia": plano_ia,
        "plano_nativo": plano_fisico(build_nativo(df_src), modo="simple"),
    }


def main() -> None:
    spark = criar_sessao("cap10_ex05_desconfie_ia", master="local[*]")
    try:
        res = comparar_ia_udf_vs_nativo(spark, rodadas=5)
        print(
            f"Linhas CVM processadas: {res['total_linhas']:,} | Iguais: {res['resultados_iguais']} | "
            f"Operador IA: {res['operador_ia']}"
        )
        print(f"Mediana IA (@udf):   {res['mediana_ia_udf']:.3f}s")
        print(f"Mediana Nativa:      {res['mediana_nativa']:.3f}s ({res['ganho_nativo']}x mais rapida)")
        print("\nPlano IA (@udf):")
        print(res["plano_ia"])
        print("\nPlano Nativo:")
        print(res["plano_nativo"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
