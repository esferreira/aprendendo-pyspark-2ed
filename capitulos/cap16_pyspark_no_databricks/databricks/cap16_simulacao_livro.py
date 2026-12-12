# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.utils import is_remote

print("Spark version:", spark.version)
print("is_remote:", is_remote())
print("currentCatalog:", spark.catalog.currentCatalog())

# COMMAND ----------

cat = spark.catalog.currentCatalog()
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cat}.aprendendo_pyspark")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {cat}.aprendendo_pyspark.landing")

dados = [
    ("P01", "Eletronicos", "SP", 1000.0, 0.10, True),
    ("P02", "Livros", "RJ", 250.0, 0.10, True),
    ("P03", "Moveis", "SP", 1000.0, 0.10, True),
    ("P04", "Eletronicos", "MG", 500.0, 0.0, False),
]
df = spark.createDataFrame(
    dados,
    ["id_pedido", "categoria", "uf", "valor_bruto", "desconto", "pago"],
)
resumo = (
    df.filter(F.col("pago") == True)
    .withColumn(
        "valor_liquido",
        F.round(F.col("valor_bruto") * (1 - F.col("desconto")), 2),
    )
    .groupBy("categoria")
    .agg(
        F.count("*").alias("qtd_pedidos"),
        F.round(F.sum("valor_liquido"), 2).alias("receita_liquida"),
    )
    .orderBy("categoria")
)
resumo.write.mode("overwrite").saveAsTable(f"{cat}.aprendendo_pyspark.resumo_pedidos")
display(spark.table(f"{cat}.aprendendo_pyspark.resumo_pedidos"))

# COMMAND ----------

dbutils.widgets.text("uf", "SP", "UF Filtro")
print("widget uf:", dbutils.widgets.get("uf"))
for nome, fn in [
    ("sparkContext", lambda: spark.sparkContext),
    ("df.rdd", lambda: resumo.rdd),
]:
    try:
        fn()
    except Exception as e:
        print(f"{nome} -> {type(e).__name__}: {str(e).splitlines()[0]}")
