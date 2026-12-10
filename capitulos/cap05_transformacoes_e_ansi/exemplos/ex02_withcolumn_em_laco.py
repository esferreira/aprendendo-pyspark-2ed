"""Exemplo 02 do Capitulo 5: withColumn em laco vs select / withColumns unico."""

import statistics
import time

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.diagnostico import plano_fisico
from aprendendo_pyspark.sessao import criar_sessao


def comparar_laco_vs_select(
    spark: SparkSession, num_colunas: int = 40, repeticoes: int = 5
) -> dict[str, object]:
    df_base = spark.range(0, 1000).withColumnRenamed("id", "base")

    def via_laco():
        df = df_base
        for i in range(num_colunas):
            df = df.withColumn(f"col_{i:02d}", F.col("base") + F.lit(i))
        return df

    def via_withcolumns():
        novas = {f"col_{i:02d}": F.col("base") + F.lit(i) for i in range(num_colunas)}
        return df_base.withColumns(novas)

    # Aquecimento do planejador
    _ = plano_fisico(via_laco())
    _ = plano_fisico(via_withcolumns())

    t_laco: list[float] = []
    t_batch: list[float] = []
    for i in range(repeticoes):
        if i % 2 == 0:
            t0 = time.perf_counter(); df_a = via_laco(); _ = df_a.columns; t_laco.append(round(time.perf_counter() - t0, 4))
            t0 = time.perf_counter(); df_b = via_withcolumns(); _ = df_b.columns; t_batch.append(round(time.perf_counter() - t0, 4))
        else:
            t0 = time.perf_counter(); df_b = via_withcolumns(); _ = df_b.columns; t_batch.append(round(time.perf_counter() - t0, 4))
            t0 = time.perf_counter(); df_a = via_laco(); _ = df_a.columns; t_laco.append(round(time.perf_counter() - t0, 4))

    plano_a = plano_fisico(via_laco(), modo="extended")
    plano_b = plano_fisico(via_withcolumns(), modo="extended")

    return {
        "mediana_laco_s": round(statistics.median(t_laco), 4),
        "mediana_withcolumns_s": round(statistics.median(t_batch), 4),
        "tamanho_plano_laco_chars": len(plano_a),
        "tamanho_plano_withcolumns_chars": len(plano_b),
    }


if __name__ == "__main__":
    spark = criar_sessao("cap05_ex02_laco_withcolumn")
    res = comparar_laco_vs_select(spark)
    print(f"Mediana planejamento withColumn em laço (40x): {res['mediana_laco_s']:.4f} s")
    print(f"Mediana planejamento withColumns único:       {res['mediana_withcolumns_s']:.4f} s")
    print(f"Tamanho do plano estendido (laço):       {res['tamanho_plano_laco_chars']:,} caracteres".replace(",", "."))
    print(f"Tamanho do plano estendido (withColumns): {res['tamanho_plano_withcolumns_chars']:,} caracteres".replace(",", "."))
    spark.stop()
