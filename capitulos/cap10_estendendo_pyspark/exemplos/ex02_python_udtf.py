"""Exemplo 2 do Cap. 10: User-Defined Table Function (UDTF) em Python."""

from typing import Iterator, Tuple

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
import pyspark.sql.types as T

from aprendendo_pyspark.sessao import criar_sessao


@F.udtf(
    returnType=T.StructType(
        [
            T.StructField("parcela", T.IntegerType()),
            T.StructField("valor_parcela", T.DoubleType()),
        ]
    )
)
class GerarParcelas:
    """Divide um valor monetario em N parcelas, ajustando centavos na ultima."""

    def eval(self, valor_total: float | None, n_parcelas: int | None) -> Iterator[Tuple[int, float]]:
        if valor_total is None or n_parcelas is None or n_parcelas <= 0:
            return
        total_centavos = round(valor_total * 100)
        base, resto = divmod(total_centavos, n_parcelas)
        for i in range(1, n_parcelas + 1):
            centavos = base + (resto if i == n_parcelas else 0)
            yield (i, centavos / 100.0)


def demonstrar_python_udtf(spark: SparkSession) -> dict[str, object]:
    """Registra GerarParcelas e executa consulta isolada e LATERAL em pedidos."""
    spark.udtf.register("gerar_parcelas", GerarParcelas)

    df_isolado = spark.sql("SELECT * FROM gerar_parcelas(100.0, 3) ORDER BY parcela")

    df_pedidos = spark.createDataFrame(
        [("PED-01", 100.0, 3), ("PED-02", 250.0, 2)],
        ["id_pedido", "valor_total", "n_parcelas"],
    )
    df_pedidos.createOrReplaceTempView("vw_cap10_pedidos")

    df_lateral = spark.sql(
        """
        SELECT p.id_pedido, g.parcela, g.valor_parcela
        FROM vw_cap10_pedidos p, LATERAL gerar_parcelas(p.valor_total, p.n_parcelas) g
        ORDER BY p.id_pedido, g.parcela
        """
    )

    soma_ped01 = round(
        sum(
            r["valor_parcela"]
            for r in df_lateral.filter(F.col("id_pedido") == "PED-01").collect()
        ),
        2,
    )
    return {
        "df_isolado": df_isolado,
        "df_lateral": df_lateral,
        "linhas_lateral": df_lateral.count(),
        "soma_ped01": soma_ped01,
    }


def main() -> None:
    spark = criar_sessao("cap10_ex02_python_udtf")
    try:
        res = demonstrar_python_udtf(spark)
        print("Chamada direta da UDTF (100.0 em 3 parcelas):")
        res["df_isolado"].show()  # type: ignore[union-attr]
        print("Uso em LATERAL sobre tabela de pedidos:")
        res["df_lateral"].show()  # type: ignore[union-attr]
        print(f"Soma das parcelas de PED-01: {res['soma_ped01']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
