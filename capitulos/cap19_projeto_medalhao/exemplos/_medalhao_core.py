"""Nucleo puro, geradores sinteticos e reconciliacao do projeto integrador medalhao (Cap. 19)."""

from __future__ import annotations

from dataclasses import dataclass
import json
import logging

from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import DecimalType, IntegerType, LongType, StringType, StructField, StructType


@dataclass(frozen=True)
class ConfigMedalhao:
    """Parametros de execucao da esteira medalhao fora das funcoes puras."""

    ambiente: str = "prod"
    lote_id: str = "2026-06"
    origem: str = "erp_pedidos"
    max_taxa_rejeicao: float = 0.10
    particoes_shuffle: int = 4


SCHEMA_PRATA = StructType(
    [
        StructField("id_pedido", StringType(), True),
        StructField("id_evento", LongType(), False),
        StructField("id_cliente", StringType(), True),
        StructField("categoria", StringType(), True),
        StructField("uf", StringType(), True),
        StructField("regiao", StringType(), False),
        StructField("segmento", StringType(), False),
        StructField("qtd", IntegerType(), True),
        StructField("valor_unit", DecimalType(18, 2), True),
        StructField("valor_total", DecimalType(18, 2), True),
        StructField("ano_mes", StringType(), True),
        StructField("ts_atualizacao", StringType(), True),
        StructField("_lote_id", StringType(), False),
    ]
)

SCHEMA_OURO = StructType(
    [
        StructField("ano_mes", StringType(), True),
        StructField("regiao", StringType(), False),
        StructField("categoria", StringType(), True),
        StructField("qtd_pedidos", LongType(), False),
        StructField("clientes_unicos", LongType(), False),
        StructField("receita_bruta", DecimalType(18, 2), True),
        StructField("ticket_medio", DecimalType(18, 2), True),
    ]
)


def gerar_dimensao_clientes(spark: SparkSession, n_clientes: int = 1_000) -> DataFrame:
    """Gera tabela dimensao deterministica de clientes (CLI-0001..CLI-1000)."""
    return (
        spark.range(1, n_clientes + 1, 1, numPartitions=2)
        .withColumn("id_cliente", F.format_string("CLI-%04d", F.col("id")))
        .withColumn(
            "regiao",
            F.when((F.col("id") % F.lit(4)) == 0, F.lit("Sudeste"))
            .when((F.col("id") % F.lit(4)) == 1, F.lit("Sul"))
            .when((F.col("id") % F.lit(4)) == 2, F.lit("Nordeste"))
            .otherwise(F.lit("Centro-Oeste")),
        )
        .withColumn(
            "segmento",
            F.when((F.col("id") % F.lit(3)) == 0, F.lit("Varejo"))
            .when((F.col("id") % F.lit(3)) == 1, F.lit("Corporativo"))
            .otherwise(F.lit("Parceiro")),
        )
        .drop("id")
    )


def gerar_lote_bruto_sujo(
    spark: SparkSession,
    n_base: int = 40_000,
    lote_id: str = "2026-06",
    particoes: int = 4,
) -> DataFrame:
    """Gera lote sintetico bruto com duplicatas de reenvio, textos sujos, erro ANSI e orfaos.

    Garante contagens deterministicas:
    - `n_base` eventos primarios + reenvios (~5%, id % 20 == 0) com timestamp anterior
      (devem perder na deduplicacao deterministica por ts_atualizacao DESC).
    - Em cada lote primario: ~2% valor string invalido ('ERRO_VALOR'), ~2% qtd <= 0,
      ~2% id_cliente inexistente ('CLI-9999').
    """
    base = spark.range(0, n_base, 1, numPartitions=particoes).withColumn("id_seq", F.col("id"))

    primarios = (
        base.withColumn("id_pedido", F.format_string("PED-%06d", F.col("id_seq")))
        .withColumn("id_evento", (F.col("id_seq") * F.lit(10) + F.lit(2)).cast("long"))
        .withColumn(
            "id_cliente",
            F.when((F.col("id_seq") % F.lit(50)) == 49, F.lit("CLI-9999")).otherwise(
                F.format_string("CLI-%04d", ((F.col("id_seq") % F.lit(1_000)) + F.lit(1)))
            ),
        )
        .withColumn(
            "categoria_raw",
            F.when((F.col("id_seq") % F.lit(3)) == 0, F.lit("  eletronicos "))
            .when((F.col("id_seq") % F.lit(3)) == 1, F.lit(" LIVROS"))
            .otherwise(F.lit("moveis  ")),
        )
        .withColumn(
            "uf_raw",
            F.when((F.col("id_seq") % F.lit(3)) == 0, F.lit(" sp "))
            .when((F.col("id_seq") % F.lit(3)) == 1, F.lit("rj "))
            .otherwise(F.lit(" mg")),
        )
        .withColumn(
            "qtd_str",
            F.when((F.col("id_seq") % F.lit(50)) == 48, F.lit("0")).otherwise(
                ((F.col("id_seq") % F.lit(4)) + F.lit(1)).cast("string")
            ),
        )
        .withColumn(
            "valor_unit_str",
            F.when((F.col("id_seq") % F.lit(50)) == 47, F.lit("ERRO_VALOR")).otherwise(
                F.round(F.lit(50.0) + (F.col("id_seq") % F.lit(5)) * F.lit(25.0), 2).cast("string")
            ),
        )
        .withColumn(
            "ano_mes",
            F.when((F.col("id_seq") % F.lit(2)) == 0, F.lit(lote_id)).otherwise(F.lit("2026-05")),
        )
        .withColumn("ts_atualizacao", F.lit("2026-06-15T12:00:00Z"))
        .drop("id", "id_seq")
    )

    # Reenvios com timestamp mais antigo (09:00) e valor unitario desatualizado (1.0)
    duplicatas_antigas = (
        base.filter((F.col("id_seq") % F.lit(20)) == 0)
        .withColumn("id_pedido", F.format_string("PED-%06d", F.col("id_seq")))
        .withColumn("id_evento", (F.col("id_seq") * F.lit(10) + F.lit(1)).cast("long"))
        .withColumn("id_cliente", F.format_string("CLI-%04d", ((F.col("id_seq") % F.lit(1_000)) + F.lit(1))))
        .withColumn("categoria_raw", F.lit("  eletronicos "))
        .withColumn("uf_raw", F.lit(" sp "))
        .withColumn("qtd_str", F.lit("1"))
        .withColumn("valor_unit_str", F.lit("1.0"))
        .withColumn(
            "ano_mes",
            F.when((F.col("id_seq") % F.lit(2)) == 0, F.lit(lote_id)).otherwise(F.lit("2026-05")),
        )
        .withColumn("ts_atualizacao", F.lit("2026-06-15T09:00:00Z"))
        .drop("id", "id_seq")
    )

    return primarios.unionByName(duplicatas_antigas)


def ingerir_bronze(df_raw: DataFrame, lote_id: str, origem: str = "erp_pedidos") -> DataFrame:
    """Camada Bronze: preserva registros brutos e anexa apenas metadados de linhagem."""
    return (
        df_raw.withColumn("_lote_id", F.lit(lote_id))
        .withColumn("_origem", F.lit(origem))
        .withColumn("_ingerido_em", F.lit("2026-06-15T12:05:00Z"))
    )


def deduplicar_pedidos_recentes(df_bronze: DataFrame) -> DataFrame:
    """Mantem exatamente a versao mais recente de cada `id_pedido` por janela deterministica."""
    janela = Window.partitionBy("id_pedido").orderBy(F.desc("ts_atualizacao"), F.desc("id_evento"))
    return (
        df_bronze.withColumn("_ordem", F.row_number().over(janela))
        .filter(F.col("_ordem") == F.lit(1))
        .drop("_ordem")
    )


def refinar_prata_e_quarentena(
    df_dedup: DataFrame,
    df_clientes: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Camada Prata + Quarentena: tipa com try_cast, padroniza, enriquece via broadcast e separa invalidos."""
    tipado = (
        df_dedup.withColumn("categoria", F.initcap(F.trim(F.col("categoria_raw"))))
        .withColumn("uf", F.upper(F.trim(F.col("uf_raw"))))
        .withColumn("qtd", F.expr("try_cast(qtd_str AS INT)"))
        .withColumn("valor_unit", F.expr("try_cast(valor_unit_str AS DECIMAL(18, 2))"))
    )

    enriquecido = tipado.join(F.broadcast(df_clientes), on="id_cliente", how="left")

    motivo = (
        F.when(F.col("valor_unit").isNull() | (F.col("valor_unit") <= F.lit(0)), F.lit("VALOR_INVALIDO"))
        .when(F.col("qtd").isNull() | (F.col("qtd") <= F.lit(0)), F.lit("QTD_INVALIDA"))
        .when(F.col("regiao").isNull(), F.lit("CLIENTE_INEXISTENTE"))
        .otherwise(F.lit(None).cast(StringType()))
    )
    classificado = enriquecido.withColumn("motivo_rejeicao", motivo)

    df_quarentena = classificado.filter(F.col("motivo_rejeicao").isNotNull()).select(
        "id_pedido",
        "id_evento",
        "id_cliente",
        "categoria_raw",
        "qtd_str",
        "valor_unit_str",
        "ano_mes",
        "_lote_id",
        "motivo_rejeicao",
    )

    df_prata = (
        classificado.filter(F.col("motivo_rejeicao").isNull())
        .withColumn("valor_total", (F.col("qtd") * F.col("valor_unit")).cast(DecimalType(18, 2)))
        .select(
            "id_pedido",
            "id_evento",
            "id_cliente",
            "categoria",
            "uf",
            "regiao",
            "segmento",
            "qtd",
            "valor_unit",
            "valor_total",
            "ano_mes",
            "ts_atualizacao",
            "_lote_id",
        )
    )
    return df_prata, df_quarentena


def agregar_ouro_faturamento(df_prata: DataFrame) -> DataFrame:
    """Camada Ouro: produto analitico agregado por mes, regiao e categoria com tipos decimais exatos."""
    return (
        df_prata.groupBy("ano_mes", "regiao", "categoria")
        .agg(
            F.count("*").alias("qtd_pedidos"),
            F.countDistinct("id_cliente").alias("clientes_unicos"),
            F.sum("valor_total").cast(DecimalType(18, 2)).alias("receita_bruta"),
            F.round(F.avg("valor_total"), 2).cast(DecimalType(18, 2)).alias("ticket_medio"),
        )
        .orderBy("ano_mes", "regiao", "categoria")
    )


def reconciliar_e_registrar_lote(
    n_bronze: int,
    n_dedup: int,
    n_prata: int,
    n_quarentena: int,
    cfg: ConfigMedalhao,
    logger: logging.Logger | None = None,
    bloquear_por_rejeicao: bool = True,
) -> dict[str, object]:
    """Verifica balanco apos deduplicacao (n_dedup == n_prata + n_quarentena) e bloqueia se taxa exceder teto."""
    n_duplicatas = int(n_bronze) - int(n_dedup)
    fechamento_ok = int(n_dedup) == (int(n_prata) + int(n_quarentena))
    taxa_rejeicao = round(int(n_quarentena) / max(int(n_dedup), 1), 4)
    aprovado = fechamento_ok and taxa_rejeicao <= cfg.max_taxa_rejeicao

    resumo = {
        "evento": "lote_medalhao_concluido",
        "ambiente": cfg.ambiente,
        "lote_id": cfg.lote_id,
        "n_bronze": int(n_bronze),
        "n_duplicatas_removidas": int(n_duplicatas),
        "n_dedup": int(n_dedup),
        "n_prata": int(n_prata),
        "n_quarentena": int(n_quarentena),
        "fechamento_ok": fechamento_ok,
        "taxa_rejeicao": taxa_rejeicao,
        "max_taxa_rejeicao": cfg.max_taxa_rejeicao,
        "qualidade_aprovada": aprovado,
    }
    if logger is not None:
        logger.info(json.dumps(resumo, sort_keys=True))
    if not fechamento_ok:
        raise AssertionError(
            f"Reconciliacao falhou apos dedup: n_dedup={n_dedup} != n_prata={n_prata} + n_quarentena={n_quarentena}"
        )
    if bloquear_por_rejeicao and taxa_rejeicao > cfg.max_taxa_rejeicao:
        raise ValueError(
            f"Publicacao da Ouro bloqueada: taxa_rejeicao={taxa_rejeicao:.2%} excedeu max_taxa_rejeicao={cfg.max_taxa_rejeicao:.2%}"
        )
    return resumo
