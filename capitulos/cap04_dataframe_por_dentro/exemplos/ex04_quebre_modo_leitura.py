"""Exemplo 04 do Capitulo 4: modos PERMISSIVE, DROPMALFORMED e FAILFAST na leitura."""

import logging
from pathlib import Path
import shutil
import tempfile

from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.sql import SparkSession, types as T

from aprendendo_pyspark.sessao import criar_sessao


def demonstrar_modos_leitura(spark: SparkSession) -> dict[str, object]:
    pasta = Path(tempfile.mkdtemp(prefix="cap04_modos_"))
    arq_csv = pasta / "linhas_quebradas.csv"
    arq_csv.write_text(
        "id,valor\n"
        "P1,100\n"
        "P2,texto_invalido\n"
        "P3,250\n",
        encoding="utf-8",
    )
    esquema_perm = T.StructType(
        [
            T.StructField("id", T.StringType(), True),
            T.StructField("valor", T.IntegerType(), True),
            T.StructField("_corrupt_record", T.StringType(), True),
        ]
    )
    esquema_rigido = T.StructType(
        [
            T.StructField("id", T.StringType(), True),
            T.StructField("valor", T.IntegerType(), True),
        ]
    )

    logger_qc = logging.getLogger("DataFrameQueryContextLogger")
    anterior = logger_qc.disabled
    logger_qc.disabled = True
    try:
        df_permissive = (
            spark.read.option("header", True)
            .option("mode", "PERMISSIVE")
            .schema(esquema_perm)
            .csv(str(arq_csv))
        )
        linhas_perm = [(r["id"], r["valor"], r["_corrupt_record"]) for r in df_permissive.collect()]

        df_drop = (
            spark.read.option("header", True)
            .option("mode", "DROPMALFORMED")
            .schema(esquema_rigido)
            .csv(str(arq_csv))
        )
        linhas_drop = [(r["id"], r["valor"]) for r in df_drop.collect()]

        erro_failfast = ""
        spark.sparkContext.setLogLevel("FATAL")
        try:
            (
                spark.read.option("header", True)
                .option("mode", "FAILFAST")
                .schema(esquema_rigido)
                .csv(str(arq_csv))
                .collect()
            )
        except (PySparkException, Py4JJavaError) as exc:
            linhas_msg = [ln.strip() for ln in str(exc).splitlines() if ln.strip()]
            erro_failfast = next(
                (ln for ln in linhas_msg if "MALFORMED_RECORD_IN_PARSING" in ln),
                linhas_msg[0] if linhas_msg else type(exc).__name__,
            )
        finally:
            spark.sparkContext.setLogLevel("WARN")

        return {
            "permissive": linhas_perm,
            "dropmalformed": linhas_drop,
            "failfast_erro": erro_failfast,
        }
    finally:
        logger_qc.disabled = anterior
        shutil.rmtree(pasta, ignore_errors=True)


if __name__ == "__main__":
    spark = criar_sessao("cap04_ex04_modos")
    res = demonstrar_modos_leitura(spark)
    print("PERMISSIVE (mantém e registra _corrupt_record):", res["permissive"])
    print("DROPMALFORMED (descarta linha quebrada):       ", res["dropmalformed"])
    print("FAILFAST (aborta o job):", res["failfast_erro"])
    spark.stop()
