"""Exemplo 3 do Cap. 9: TIMESTAMP vs TIMESTAMP_NTZ e impacto de timeZone na sessao."""

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao


def comparar_timestamps_e_fusos(spark: SparkSession) -> dict[str, object]:
    """Mostra comportamento de TIMESTAMP (instant) vs TIMESTAMP_NTZ (relogio local)."""
    fuso_original = spark.conf.get("spark.sql.session.timeZone")
    dados = [
        ("EV1", "2026-11-16T01:30:00Z", "2026-11-15 22:30:00"),
    ]
    df = spark.createDataFrame(dados, ["id_evento", "iso_utc", "relogio_local"])

    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        df_utc = df.select(
            "id_evento",
            F.to_timestamp("iso_utc").alias("ts_instante"),
            F.to_timestamp_ntz("relogio_local", F.lit("yyyy-MM-dd HH:mm:ss")).alias(
                "ts_ntz"
            ),
        ).select(
            "id_evento",
            "ts_instante",
            F.date_format("ts_instante", "yyyy-MM-dd HH:mm:ss").alias("fmt_instante_utc"),
            F.to_date("ts_instante").cast("string").alias("dia_utc"),
            "ts_ntz",
            F.date_format("ts_ntz", "yyyy-MM-dd HH:mm:ss").alias("fmt_ntz_utc"),
        )
        linha_utc = df_utc.collect()[0].asDict()

        # Muda o fuso da sessao para Brasilia (-03:00): TIMESTAMP muda a exibicao/dia; NTZ nao
        spark.conf.set("spark.sql.session.timeZone", "America/Sao_Paulo")
        df_sp = df.select(
            "id_evento",
            "iso_utc",
            F.to_timestamp("iso_utc").alias("ts_instante"),
            F.to_timestamp_ntz("relogio_local", F.lit("yyyy-MM-dd HH:mm:ss")).alias(
                "ts_ntz"
            ),
        ).select(
            "id_evento",
            F.date_format("ts_instante", "yyyy-MM-dd HH:mm:ss").alias("fmt_instante_sp"),
            F.to_date("ts_instante").cast("string").alias("dia_sp"),
            F.date_format("ts_ntz", "yyyy-MM-dd HH:mm:ss").alias("fmt_ntz_sp"),
            F.date_format(
                F.from_utc_timestamp(F.to_timestamp_ntz("iso_utc", F.lit("yyyy-MM-dd'T'HH:mm:ss'Z'")), "America/Sao_Paulo"),
                "yyyy-MM-dd HH:mm:ss",
            ).alias("ntz_convertido_sp"),
        )
        linha_sp = df_sp.collect()[0].asDict()
    finally:
        spark.conf.set("spark.sql.session.timeZone", fuso_original)

    return {
        "fuso_original": fuso_original,
        "utc": linha_utc,
        "sao_paulo": linha_sp,
    }


def main() -> None:
    spark = criar_sessao("cap09_ex03_timestamps_fusos")
    try:
        res = comparar_timestamps_e_fusos(spark)
        u = res["utc"]
        s = res["sao_paulo"]
        print(f"Fuso original da sessao: {res['fuso_original']}")
        print(
            f"[Sessao em UTC]           TIMESTAMP -> {u['fmt_instante_utc']} (dia {u['dia_utc']}) | "
            f"TIMESTAMP_NTZ -> {u['fmt_ntz_utc']}"
        )
        print(
            f"[Sessao America/Sao_Paulo] TIMESTAMP -> {s['fmt_instante_sp']} (dia {s['dia_sp']}) | "
            f"TIMESTAMP_NTZ -> {s['fmt_ntz_sp']}"
        )
        print(
            f"[from_utc_timestamp NTZ]   2026-11-16T01:30:00Z -> {s['ntz_convertido_sp']}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
