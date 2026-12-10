"""Exemplo 4 do Cap. 10: Quebre de proposito (@udf bloqueia otimizacao + erro de schema em DataSource)."""

from pathlib import Path
import tempfile
from typing import Iterator, Tuple

from pyspark.sql import SparkSession
from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition
import pyspark.sql.functions as F
import pyspark.sql.types as T

from aprendendo_pyspark.diagnostico import plano_fisico
from aprendendo_pyspark.sessao import criar_sessao


@F.udf(T.StringType())
def _udf_normalizar_uf(uf):
    return uf.strip().upper() if uf is not None else None


class ReaderQuebrado(DataSourceReader):
    """Retorna 1 coluna quando o schema declarado exige 2 colunas."""

    def read(self, partition: InputPartition) -> Iterator[Tuple[int]]:
        yield (1,)


class DataSourceComSchemaQuebrado(DataSource):
    """DataSource que promete 2 colunas ('id INT, nome STRING') mas devolve 1."""

    @classmethod
    def name(cls) -> str:
        return "fonte_quebrada_cap10"

    def schema(self) -> str:
        return "id INT, nome STRING"

    def reader(self, schema) -> DataSourceReader:
        return ReaderQuebrado()


def demonstrar_falhas_extensao(spark: SparkSession) -> dict[str, object]:
    """Mostra bloqueio de pushdown com @udf e DATA_SOURCE_RETURN_SCHEMA_MISMATCH."""
    with tempfile.TemporaryDirectory() as tmpdir:
        arq_csv = Path(tmpdir) / "amostra.csv"
        arq_csv.write_text("id,uf,valor\n1,sp,100.0\n2,rj,200.0\n", encoding="utf-8")

        df = spark.read.option("header", True).option("inferSchema", True).csv(str(arq_csv))
        df_com_udf = df.filter(_udf_normalizar_uf(F.col("uf")) == "SP")
        df_nativo = df.filter(F.upper(F.trim(F.col("uf"))) == "SP")

        plano_udf = plano_fisico(df_com_udf, modo="simple")
        plano_nativo = plano_fisico(df_nativo, modo="simple")

    spark.dataSource.register(DataSourceComSchemaQuebrado)
    erro_datasource = ""
    try:
        spark.read.format("fonte_quebrada_cap10").load().collect()
    except Exception as exc:
        linhas_erro = str(exc).splitlines()
        erro_datasource = next(
            (ln for ln in linhas_erro if "DATA_SOURCE_RETURN_SCHEMA_MISMATCH" in ln),
            linhas_erro[0],
        )

    return {
        "plano_udf": plano_udf,
        "plano_nativo": plano_nativo,
        "tem_eval_python_na_udf": ("EvalPython" in plano_udf),
        "tem_eval_python_no_nativo": ("EvalPython" in plano_nativo),
        "erro_datasource": erro_datasource,
    }


def main() -> None:
    spark = criar_sessao("cap10_ex04_quebre_extensoes")
    try:
        res = demonstrar_falhas_extensao(spark)
        print("1) Plano COM @udf (observe ArrowEvalPython / BatchEvalPython antes do filtro):")
        print(res["plano_udf"])
        print("\n2) Plano NATIVO (sem worker Python; filtro direto sobre Scan):")
        print(res["plano_nativo"])
        print("\n3) Erro ao violar schema() no Python Data Source:")
        print(" ", res["erro_datasource"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
