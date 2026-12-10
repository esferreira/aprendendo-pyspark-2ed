"""Exemplo 02 do Capitulo 4: inferSchema silencioso vs schema explicito (StructType)."""

from pathlib import Path
import shutil
import statistics
import tempfile
import time

from pyspark.sql import SparkSession, types as T

from aprendendo_pyspark.sessao import criar_sessao

CAMINHO_PEDIDOS = (
    Path(__file__).resolve().parents[3] / "dados" / "pedidos_varejo.csv"
)


def demonstrar_schema_e_zeros(spark: SparkSession) -> dict[str, object]:
    pasta = Path(tempfile.mkdtemp(prefix="cap04_schema_"))
    arq_csv = pasta / "clientes_sujos.csv"
    arq_csv.write_text(
        "id;cep;data_cadastro;valor_cota\n"
        "1;01310100;10/12/2026;125.50\n"
        "2;04538132;05/01/2026;N/A\n"
        "3;20040002;18/03/2026;98.10\n",
        encoding="utf-8",
    )

    try:
        # 1. inferSchema=True perde o zero à esquerda do CEP (vira int) e trava valor_cota como string por causa de "N/A".
        df_inferido = (
            spark.read.option("header", True)
            .option("sep", ";")
            .option("inferSchema", True)
            .csv(str(arq_csv))
        )

        # 2. Schema explícito + dateFormat + nullValue preserva "01310100" e converte data/valor corretamente.
        esquema_explicito = T.StructType(
            [
                T.StructField("id", T.IntegerType(), nullable=False),
                T.StructField("cep", T.StringType(), nullable=False),
                T.StructField("data_cadastro", T.DateType(), nullable=True),
                T.StructField("valor_cota", T.DoubleType(), nullable=True),
            ]
        )
        df_explicito = (
            spark.read.option("header", True)
            .option("sep", ";")
            .option("dateFormat", "dd/MM/yyyy")
            .option("nullValue", "N/A")
            .schema(esquema_explicito)
            .csv(str(arq_csv))
        )

        # 3. Medição justa em pedidos_varejo.csv: inferSchema vs schema explícito.
        esquema_pedidos = T.StructType(
            [
                T.StructField("id_pedido", T.StringType(), False),
                T.StructField("data_pedido", T.DateType(), True),
                T.StructField("id_cliente", T.StringType(), True),
                T.StructField("regiao", T.StringType(), True),
                T.StructField("categoria", T.StringType(), True),
                T.StructField("quantidade", T.IntegerType(), True),
                T.StructField("preco_unitario", T.DoubleType(), True),
                T.StructField("status", T.StringType(), True),
            ]
        )

        def ler_inferido() -> int:
            return (
                spark.read.option("header", True)
                .option("inferSchema", True)
                .csv(str(CAMINHO_PEDIDOS))
                .count()
            )

        def ler_explicito() -> int:
            return (
                spark.read.option("header", True)
                .schema(esquema_pedidos)
                .csv(str(CAMINHO_PEDIDOS))
                .count()
            )

        _ = ler_inferido()
        _ = ler_explicito()
        t_inf: list[float] = []
        t_exp: list[float] = []
        for i in range(5):
            if i % 2 == 0:
                t0 = time.perf_counter(); ler_inferido(); t_inf.append(round(time.perf_counter() - t0, 4))
                t0 = time.perf_counter(); ler_explicito(); t_exp.append(round(time.perf_counter() - t0, 4))
            else:
                t0 = time.perf_counter(); ler_explicito(); t_exp.append(round(time.perf_counter() - t0, 4))
                t0 = time.perf_counter(); ler_inferido(); t_inf.append(round(time.perf_counter() - t0, 4))

        return {
            "dtypes_inferido": df_inferido.dtypes,
            "ceps_inferido": [r["cep"] for r in df_inferido.select("cep").collect()],
            "dtypes_explicito": df_explicito.dtypes,
            "linhas_explicito": [
                (r["id"], r["cep"], str(r["data_cadastro"]), r["valor_cota"])
                for r in df_explicito.collect()
            ],
            "mediana_inferido_s": round(statistics.median(t_inf), 4),
            "mediana_explicito_s": round(statistics.median(t_exp), 4),
        }
    finally:
        shutil.rmtree(pasta, ignore_errors=True)


if __name__ == "__main__":
    spark = criar_sessao("cap04_ex02_schema")
    res = demonstrar_schema_e_zeros(spark)
    print("Tipos inferidos:", res["dtypes_inferido"])
    print("CEPs inferidos (perdeu o zero!):", res["ceps_inferido"])
    print("\nTipos explícitos:", res["dtypes_explicito"])
    print("Linhas com schema explícito:", res["linhas_explicito"])
    print(f"\nMediana leitura+count (inferSchema=True): {res['mediana_inferido_s']:.4f} s")
    print(f"Mediana leitura+count (schema explícito): {res['mediana_explicito_s']:.4f} s")
    spark.stop()
