"""Solucoes comentadas dos exercicios do Capitulo 9."""

from pyspark.sql import DataFrame
import pyspark.sql.functions as F


def achatar_municipios_ibge(df_municipios: DataFrame) -> DataFrame:
    return df_municipios.select(
        F.col("id").alias("id_municipio"),
        F.col("nome").alias("municipio"),
        F.col("microrregiao.nome").alias("microrregiao"),
        F.col("microrregiao.mesorregiao.UF.sigla").alias("uf"),
        F.col("`regiao-imediata`.`regiao-intermediaria`.nome").alias(
            "regiao_intermediaria"
        ),
    ).orderBy("id_municipio")


def calcular_totais_com_hof(df_pedidos: DataFrame) -> DataFrame:
    total_bruto = F.coalesce(
        F.round(
            F.aggregate(
                "itens",
                F.lit(0.0),
                lambda acc, x: acc + (x["preco"] * x["qtd"]),
            ),
            2,
        ),
        F.lit(0.0),
    ).alias("total_bruto")

    qtd_itens_caros = F.size(
        F.coalesce(F.filter("itens", lambda x: x["preco"] >= 100.0), F.array())
    ).alias("qtd_itens_caros")

    return df_pedidos.select("id_pedido", total_bruto, qtd_itens_caros).orderBy("id_pedido")


def auditar_webhooks_variant(df_eventos: DataFrame) -> DataFrame:
    return (
        df_eventos.select(
            "id_evento",
            F.try_parse_json("payload_json").alias("v"),
        )
        .select(
            "id_evento",
            F.col("v").isNotNull().alias("json_valido"),
            F.try_variant_get("v", "$.tipo", "STRING").alias("tipo_evento"),
            F.try_variant_get("v", "$.pagamento.valor", "DOUBLE").alias("valor_pago"),
        )
        .orderBy("id_evento")
    )
