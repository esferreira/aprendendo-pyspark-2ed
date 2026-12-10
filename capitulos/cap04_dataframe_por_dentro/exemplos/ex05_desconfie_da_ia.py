"""Exemplo 05 do Capitulo 4: codigo de IA com inferSchema + fillna(0) cego."""

from pathlib import Path
import shutil
import tempfile

from pyspark.sql import SparkSession, functions as F, types as T

from aprendendo_pyspark.sessao import criar_sessao


def comparar_ia_vs_corrigido(spark: SparkSession) -> dict[str, object]:
    pasta = Path(tempfile.mkdtemp(prefix="cap04_ia_"))
    arq_csv = pasta / "amostra_notas.csv"
    arq_csv.write_text(
        "cep,preco\n"
        "01310100,100.0\n"
        "04538132,200.0\n"
        "01001000,\n",
        encoding="utf-8",
    )

    try:
        # Código da IA: infere tudo e chama fillna(0) no DataFrame inteiro.
        df_ia = spark.read.option("header", True).option("inferSchema", True).csv(str(arq_csv)).fillna(0)
        media_ia = df_ia.agg(F.round(F.avg("preco"), 2).alias("media")).collect()[0]["media"]
        ceps_ia = [r["cep"] for r in df_ia.select("cep").collect()]

        # Versão corrigida: schema explícito mantém CEP como string e preserva NULL em preco.
        esquema = T.StructType(
            [
                T.StructField("cep", T.StringType(), False),
                T.StructField("preco", T.DoubleType(), True),
            ]
        )
        df_ok = spark.read.option("header", True).schema(esquema).csv(str(arq_csv))
        media_ok = df_ok.agg(F.round(F.avg("preco"), 2).alias("media")).collect()[0]["media"]
        ceps_ok = [r["cep"] for r in df_ok.select("cep").collect()]

        return {
            "ceps_ia": ceps_ia,
            "media_ia": float(media_ia),
            "ceps_ok": ceps_ok,
            "media_ok": float(media_ok),
        }
    finally:
        shutil.rmtree(pasta, ignore_errors=True)


if __name__ == "__main__":
    spark = criar_sessao("cap04_ex05_desconfie_ia")
    res = comparar_ia_vs_corrigido(spark)
    print(f"Versão IA        -> CEPs={res['ceps_ia']} | média={res['media_ia']}")
    print(f"Versão corrigida -> CEPs={res['ceps_ok']} | média={res['media_ok']}")
    spark.stop()
