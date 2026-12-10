"""Exemplo 08 do Capitulo 3: multiplas particoes com dados abertos reais da CVM."""

from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.formatacao import formatar_reais
from aprendendo_pyspark.sessao import criar_sessao

PASTA_CVM = (
    Path(__file__).resolve().parents[3] / "dados" / "abertos" / "cvm_fundos"
)


def explorar_particoes_cvm(spark: SparkSession) -> dict[str, object] | None:
    arquivos = sorted(PASTA_CVM.glob("inf_diario_fi_*.csv"))
    if not arquivos:
        return None

    caminhos = [str(p) for p in arquivos]

    # 1. Leitura com configuracao padrao (128 MB por particao).
    spark.conf.set("spark.sql.files.maxPartitionBytes", str(128 * 1024 * 1024))
    df_padrao = (
        spark.read.option("header", True)
        .option("sep", ";")
        .option("inferSchema", True)
        .csv(caminhos)
    )
    particoes_128mb = (
        df_padrao.select(F.spark_partition_id().alias("pid")).distinct().count()
    )

    # 2. Reduzindo maxPartitionBytes para 32 MB: o Spark divide em mais particoes/tarefas.
    spark.conf.set("spark.sql.files.maxPartitionBytes", str(32 * 1024 * 1024))
    df_32mb = (
        spark.read.option("header", True)
        .option("sep", ";")
        .option("inferSchema", True)
        .csv(caminhos)
    )
    particoes_32mb = (
        df_32mb.withColumn("pid", F.spark_partition_id())
        .groupBy("pid")
        .agg(F.count("*").alias("linhas"))
        .orderBy("pid")
        .collect()
    )

    # Pergunta real: qual o total de linhas e quantos fundos distintos existem no trimestre?
    metricas = df_32mb.agg(
        F.count("*").alias("total_registros"),
        F.countDistinct("CNPJ_FUNDO_CLASSE").alias("fundos_distintos"),
        F.round(F.sum("CAPTC_DIA"), 2).alias("captacao_bruta_periodo"),
        F.round(F.sum("RESG_DIA"), 2).alias("resgates_periodo"),
    ).collect()[0]

    # Restaura o padrao de fabrica ao finalizar.
    spark.conf.set("spark.sql.files.maxPartitionBytes", str(128 * 1024 * 1024))

    return {
        "arquivos": [p.name for p in arquivos],
        "particoes_128mb": particoes_128mb,
        "particoes_32mb": [(r["pid"], r["linhas"]) for r in particoes_32mb],
        "total_registros": metricas["total_registros"],
        "fundos_distintos": metricas["fundos_distintos"],
        "captacao_bruta_periodo": float(metricas["captacao_bruta_periodo"] or 0.0),
        "resgates_periodo": float(metricas["resgates_periodo"] or 0.0),
    }


if __name__ == "__main__":
    spark = criar_sessao("cap03_ex08_cvm_particoes")
    res = explorar_particoes_cvm(spark)
    if res is None:
        print("Conjunto aberto da CVM não encontrado.")
        print("Execute primeiro: uv run python dados/baixar_dados.py")
    else:
        print(f"Arquivos lidos ({len(res['arquivos'])}): {', '.join(res['arquivos'])}")
        print(f"Partições com maxPartitionBytes = 128 MB: {res['particoes_128mb']}")
        print(f"Partições com maxPartitionBytes =  32 MB: {len(res['particoes_32mb'])}")
        for pid, linhas in res["particoes_32mb"]:
            print(f"  partição {pid}: {linhas:,} linhas".replace(",", "."))
        print("\n=== Panorama real dos fundos (CVM set-nov/2026) ===")
        print(f"Registros diários analisados: {res['total_registros']:,}".replace(",", "."))
        print(f"Fundos/classes distintos:     {res['fundos_distintos']:,}".replace(",", "."))
        print(f"Captação bruta acumulada:     {formatar_reais(res['captacao_bruta_periodo'])}")
        print(f"Resgates acumulados:          {formatar_reais(res['resgates_periodo'])}")
    spark.stop()
