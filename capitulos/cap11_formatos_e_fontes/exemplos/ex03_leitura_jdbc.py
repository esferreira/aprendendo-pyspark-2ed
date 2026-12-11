"""Exemplo 3 do Cap. 11: gravacao e leitura JDBC paralela com Apache Derby embutido."""

from pathlib import Path
import shutil

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.diagnostico import plano_fisico
from aprendendo_pyspark.escrita import verificar_contagem_linhas
from aprendendo_pyspark.sessao import criar_sessao

RAIZ_REPO = Path(__file__).resolve().parents[3]
ARQ_IBGE = RAIZ_REPO / "dados" / "abertos" / "ibge_localidades" / "municipios.json"
PASTA_DERBY_PADRAO = Path("saidas/cap11/banco_derby")
DRIVER_DERBY = "org.apache.derby.jdbc.EmbeddedDriver"


def carregar_municipios_plano(
    spark: SparkSession, caminho_json: Path | str | None = None
):
    """Extrai tabela relacional plana (id, nome, uf, regiao) dos municipios do IBGE."""
    alvo = Path(caminho_json) if caminho_json is not None else ARQ_IBGE
    if alvo.exists():
        df_bruto = spark.read.option("multiLine", True).json(str(alvo))
        return df_bruto.select(
            F.col("id").cast("int").alias("id_municipio"),
            F.coalesce(F.col("nome"), F.lit("Sem nome")).cast("string").alias("nome"),
            F.coalesce(
                F.col("microrregiao.mesorregiao.UF.sigla"),
                F.col("`regiao-imediata`.`regiao-intermediaria`.UF.sigla"),
                F.lit("ND"),
            )
            .cast("string")
            .alias("uf"),
            F.coalesce(
                F.col("microrregiao.mesorregiao.UF.regiao.nome"),
                F.col("`regiao-imediata`.`regiao-intermediaria`.UF.regiao.nome"),
                F.lit("Nao informada"),
            )
            .cast("string")
            .alias("regiao"),
        )

    return spark.createDataFrame(
        [
            (1100015, "Alta Floresta D'Oeste", "RO", "Norte"),
            (2304400, "Fortaleza", "CE", "Nordeste"),
            (3106200, "Belo Horizonte", "MG", "Sudeste"),
            (3550308, "Sao Paulo", "SP", "Sudeste"),
            (4106902, "Curitiba", "PR", "Sul"),
            (5300108, "Brasilia", "DF", "Centro-Oeste"),
        ],
        schema="id_municipio INT, nome STRING, uf STRING, regiao STRING",
    )


def demonstrar_jdbc_derby(
    spark: SparkSession,
    pasta_banco: Path | str = PASTA_DERBY_PADRAO,
    caminho_json: Path | str | None = None,
) -> dict[str, object]:
    """Grava municipios no Apache Derby e compara leitura simples, particionada e query."""
    banco = Path(pasta_banco)
    if banco.exists():
        shutil.rmtree(banco)
    banco.parent.mkdir(parents=True, exist_ok=True)
    url = f"jdbc:derby:{banco.as_posix()};create=true"

    df_mun = carregar_municipios_plano(spark, caminho_json)
    linhas_origem = df_mun.count()
    df_mun.coalesce(1).write.format("jdbc").option("url", url).option(
        "dbtable", "MUNICIPIOS_IBGE"
    ).option("driver", DRIVER_DERBY).option(
        "createTableColumnTypes",
        "id_municipio INT, nome VARCHAR(120), uf VARCHAR(2), regiao VARCHAR(40)",
    ).mode("overwrite").save()

    df_simples = (
        spark.read.format("jdbc")
        .option("url", url)
        .option("dbtable", "MUNICIPIOS_IBGE")
        .option("driver", DRIVER_DERBY)
        .load()
    )
    total_gravado = df_simples.count()
    verificar_contagem_linhas(linhas_origem, total_gravado, "ex03_jdbc_derby")

    particoes_simples = [
        (int(r["part"]), int(r["qtd"]))
        for r in df_simples.groupBy(F.spark_partition_id().alias("part"))
        .count()
        .withColumnRenamed("count", "qtd")
        .orderBy("part")
        .collect()
    ]

    limites = df_simples.agg(
        F.min("id_municipio").alias("min_id"),
        F.max("id_municipio").alias("max_id"),
    ).collect()[0]

    df_paralelo = (
        spark.read.format("jdbc")
        .option("url", url)
        .option("dbtable", "MUNICIPIOS_IBGE")
        .option("driver", DRIVER_DERBY)
        .option("partitionColumn", "id_municipio")
        .option("lowerBound", int(limites["min_id"]))
        .option("upperBound", int(limites["max_id"]))
        .option("numPartitions", 4)
        .load()
    )
    particoes_paralelas = [
        (int(r["part"]), int(r["qtd"]))
        for r in df_paralelo.groupBy(F.spark_partition_id().alias("part"))
        .count()
        .withColumnRenamed("count", "qtd")
        .orderBy("part")
        .collect()
    ]
    verificar_contagem_linhas(
        linhas_origem, sum(q for _, q in particoes_paralelas), "ex03_jdbc_paralelo"
    )

    df_filtro_sp = df_paralelo.filter(F.col("uf") == "SP").select("id_municipio", "nome")
    plano_sp = plano_fisico(df_filtro_sp)
    total_sp = df_filtro_sp.count()

    df_query = (
        spark.read.format("jdbc")
        .option("url", url)
        .option(
            "query",
            'SELECT "regiao" AS "regiao", COUNT(*) AS "qtd_municipios" FROM MUNICIPIOS_IBGE GROUP BY "regiao"',
        )
        .option("driver", DRIVER_DERBY)
        .load()
        .orderBy(F.desc("qtd_municipios"))
    )
    resumo_regioes = [
        (str(r["regiao"]), int(r["qtd_municipios"])) for r in df_query.collect()
    ]
    verificar_contagem_linhas(
        linhas_origem, sum(q for _, q in resumo_regioes), "ex03_jdbc_query"
    )

    return {
        "url_jdbc": url,
        "total_gravado": total_gravado,
        "particoes_simples": particoes_simples,
        "limites_id": (int(limites["min_id"]), int(limites["max_id"])),
        "particoes_paralelas": particoes_paralelas,
        "total_sp": total_sp,
        "plano_jdbc_sp": plano_sp,
        "resumo_query_regioes": resumo_regioes,
    }


def main() -> None:
    spark = criar_sessao(
        "cap11_ex03_jdbc", master="local[2]", particoes_shuffle=4, memoria_driver="512m"
    )
    try:
        res = demonstrar_jdbc_derby(spark)
        print(
            f"Tabela MUNICIPIOS_IBGE gravada e conferida em {res['url_jdbc']} | "
            f"linhas={res['total_gravado']}"
        )
        print(f"Leitura simples (sem partitionColumn): {res['particoes_simples']}")
        print(
            f"Leitura paralela (id_municipio de {res['limites_id'][0]} a {res['limites_id'][1]}, "
            f"4 particoes): {res['particoes_paralelas']}"
        )
        print(f"\nFiltro pushed down para uf = 'SP' (total={res['total_sp']}):")
        print(res["plano_jdbc_sp"])
        print("\nConsulta agregada executada no banco via option('query', ...):")
        for regiao, qtd in res["resumo_query_regioes"]:
            print(f"  - {regiao}: {qtd}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
