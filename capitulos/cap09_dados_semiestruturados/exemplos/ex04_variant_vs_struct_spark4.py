"""Exemplo 4 do Cap. 9: VARIANT no Spark 4.3 vs STRUCT para evolucao de esquema."""

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao


def comparar_variant_e_struct(spark: SparkSession) -> dict[str, object]:
    """Lê JSONs heterogeneos de webhooks com parse_json/try_parse_json e variant_get."""
    eventos = [
        ("E1", '{"versao": 1, "tipo": "compra", "pagamento": {"valor": 150.50, "meio": "pix"}}'),
        ("E2", '{"versao": 2, "tipo": "compra", "pagamento": {"valor": "199.90", "parcelas": 3}, "cupom": "BEMVINDO"}'),
        ("E3", '{"versao": 3, "tipo": "estorno", "pagamento": {"valor": 80}, "tags": ["parcial", "app"]}'),
        ("E4", "{json_corrompido_sem_fechar"),
    ]
    df_bruto = spark.createDataFrame(eventos, ["id_evento", "payload_json"])

    # Esquema rigido via schema_of_json sobre E1 perderia 'cupom', 'parcelas', 'tags'
    esquema_e1 = spark.range(1).select(F.schema_of_json(F.lit(eventos[0][1]))).collect()[0][0]
    df_struct = df_bruto.select(
        "id_evento",
        F.from_json("payload_json", esquema_e1).alias("dados"),
    )

    # Spark 4.3 VARIANT preserva TODA a arvore heterogenea; try_parse_json evita abortar em E4
    df_variant = df_bruto.select(
        "id_evento",
        F.try_parse_json("payload_json").alias("v"),
    ).select(
        "id_evento",
        F.col("v").isNotNull().alias("json_valido"),
        F.schema_of_variant("v").alias("esquema_inferido_linha"),
        F.try_variant_get("v", "$.tipo", "STRING").alias("tipo"),
        F.try_variant_get("v", "$.pagamento.valor", "DOUBLE").alias("valor_pago"),
        F.try_variant_get("v", "$.pagamento.parcelas", "INT").alias("parcelas"),
        F.try_variant_get("v", "$.cupom", "STRING").alias("cupom"),
        F.variant_get("v", "$.tags[0]", "STRING").alias("primeira_tag"),
    ).orderBy("id_evento")

    linhas = {r["id_evento"]: r.asDict() for r in df_variant.collect()}

    return {
        "esquema_struct_e1": esquema_e1,
        "df_struct": df_struct,
        "df_variant": df_variant,
        "linhas": linhas,
    }


def main() -> None:
    spark = criar_sessao("cap09_ex04_variant_spark4")
    try:
        res = comparar_variant_e_struct(spark)
        print("Schema inferido apenas a partir de E1 (STRUCT rigido):")
        print(" ", res["esquema_struct_e1"])
        print("\nSchema VARIANT (cada linha carrega sua propria estrutura) + extracao segura:")
        res["df_variant"].show(truncate=False)  # type: ignore[union-attr]
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
