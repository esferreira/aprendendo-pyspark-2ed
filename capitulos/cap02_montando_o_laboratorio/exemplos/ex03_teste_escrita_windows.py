"""Exemplo 03 do Capitulo 2: comportamento real de escrita Parquet/CSV no Windows."""

from pathlib import Path
import shutil
import tempfile

from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao


def testar_escrita_parquet(spark: SparkSession) -> tuple[bool, str]:
    df = spark.createDataFrame([("SP", 1), ("PE", 2)], ["uf", "codigo"])
    pasta_temp = Path(tempfile.mkdtemp(prefix="pyspark_cap02_escrita_"))
    destino = pasta_temp / "amostra_parquet"

    try:
        df.write.mode("overwrite").parquet(str(destino))
        arquivos = sorted(p.name for p in destino.iterdir())
        return True, f"Escrita OK! Arquivos gerados: {arquivos}"
    except Exception as exc:
        linhas = str(exc).splitlines()
        resumo = " | ".join(linhas[:3])
        return False, resumo
    finally:
        shutil.rmtree(pasta_temp, ignore_errors=True)


if __name__ == "__main__":
    spark = criar_sessao("cap02_ex03_escrita")
    ok, detalhe = testar_escrita_parquet(spark)
    print(f"Resultado da escrita Parquet: {'SUCESSO' if ok else 'FALHOU'}")
    print(f"Detalhe: {detalhe}")
    spark.stop()
