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
    """Mostra 3 planos CSV (@udf vs funcao nativa vs igualdade simples) e erro de Data Source."""
    with tempfile.TemporaryDirectory() as tmpdir:
        arq_csv = Path(tmpdir) / "amostra.csv"
        arq_csv.write_text("id,uf,valor\n1,sp,100.0\n2,rj,200.0\n", encoding="utf-8")

        df = spark.read.option("header", True).option("inferSchema", True).csv(str(arq_csv))
        df_com_udf = df.filter(_udf_normalizar_uf(F.col("uf")) == "SP")
        udf_arrow_explicito = F.udf(
            lambda uf: uf.strip().upper() if uf is not None else None,
            T.StringType(),
            useArrow=True,
        )
        df_udf_use_arrow = df.filter(udf_arrow_explicito(F.col("uf")) == "SP")
        df_nativo_funcao = df.filter(F.upper(F.trim(F.col("uf"))) == "SP")
        df_nativo_igualdade = df.filter(F.col("uf") == "sp")

        plano_udf = plano_fisico(df_com_udf, modo="simple")
        plano_udf_use_arrow = plano_fisico(df_udf_use_arrow, modo="simple")
        plano_nativo_funcao = plano_fisico(df_nativo_funcao, modo="simple")
        plano_nativo_igualdade = plano_fisico(df_nativo_igualdade, modo="simple")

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
        "plano_udf_use_arrow": plano_udf_use_arrow,
        "plano_nativo": plano_nativo_funcao,
        "plano_nativo_igualdade": plano_nativo_igualdade,
        "tem_eval_python_na_udf": ("EvalPython" in plano_udf),
        "tem_arrow_eval_com_use_arrow": ("ArrowEvalPython" in plano_udf_use_arrow),
        "tem_eval_python_no_nativo": ("EvalPython" in plano_nativo_funcao),
        "erro_datasource": erro_datasource,
    }


def main() -> None:
    spark = criar_sessao("cap10_ex04_quebre_extensoes")
    try:
        res = demonstrar_falhas_extensao(spark)
        print("1) Plano COM @udf em nivel de modulo (criada sem sessao -> BatchEvalPython; DataFilters=[]):")
        print(res["plano_udf"])
        print("\n2) Plano NATIVO com upper(trim(uf)) (sem Python worker; DataFilters sim, PushedFilters=[]):")
        print(res["plano_nativo"])
        print("\n3) Plano NATIVO com igualdade simples uf = 'sp' (PushedFilters=[IsNotNull(uf), EqualTo(uf,sp)]):")
        print(res["plano_nativo_igualdade"])
        print("\n4) Plano com useArrow=True explicito (ArrowEvalPython independente da ordem):")
        print(res["plano_udf_use_arrow"])
        print("\n5) Erro ao violar schema() no Python Data Source:")
        print(" ", res["erro_datasource"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
