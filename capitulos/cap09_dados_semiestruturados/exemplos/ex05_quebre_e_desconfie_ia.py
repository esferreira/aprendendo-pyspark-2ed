"""Exemplo 5 do Cap. 9: Quebre de proposito + Desconfie da IA em dados semiestruturados."""

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao


def demonstrar_armadilhas_semiestruturados(spark: SparkSession) -> dict[str, object]:
    """Compara parse_json quebrando em ANSI e regexp_extract de IA vs try_variant_get."""
    # 1) Quebre de proposito: parse_json estrito em payload malformado
    df_erro = spark.createDataFrame(
        [("E1", '{"ok": true}'), ("E_BAD", "{sem_aspa: 123")],
        ["id_ev", "payload"],
    )
    erro_parse = ""
    try:
        df_erro.select(F.parse_json("payload").alias("v")).collect()
    except Exception as exc:
        linhas_erro = str(exc).splitlines()
        erro_parse = next(
            (ln for ln in linhas_erro if "MALFORMED_RECORD" in ln),
            linhas_erro[0],
        )

    # 2) Desconfie da IA: regexp_extract em JSON bruto erra quando ha chave repetida
    payloads = [
        ("W1", '{"desconto": {"valor": 10.0}, "pagamento": {"valor": 199.90}}'),
        ("W2", '{"pagamento": {"meio": "pix", "valor": 85.00}, "taxa": {"valor": 2.5}}'),
        ("W3", "{payload_corrompido"),
    ]
    df_ia_vs_ok = spark.createDataFrame(payloads, ["id_webhook", "payload"])

    # Codigo tipico sugerido por IA para "evitar schema": regex no texto cru!
    # Pega o PRIMEIRO "valor" do JSON em W1 (10.0 de desconto, nao 199.90 do pagamento!)
    df_resultado = df_ia_vs_ok.select(
        "id_webhook",
        F.regexp_extract("payload", r'"valor"\s*:\s*([0-9.]+)', 1)
        .try_cast("double")
        .alias("valor_ia_regex"),
        F.try_variant_get(
            F.try_parse_json("payload"), "$.pagamento.valor", "DOUBLE"
        ).alias("valor_correto_variant"),
    ).orderBy("id_webhook")

    linhas = {r["id_webhook"]: r.asDict() for r in df_resultado.collect()}
    return {
        "erro_parse_estrito": erro_parse,
        "df_resultado": df_resultado,
        "linhas": linhas,
    }


def main() -> None:
    spark = criar_sessao("cap09_ex05_quebre_desconfie_ia")
    try:
        res = demonstrar_armadilhas_semiestruturados(spark)
        print("Erro com parse_json estrito em JSON invalido:")
        print(" ", res["erro_parse_estrito"])
        print("\nComparacao: regexp_extract sugerido por IA vs try_parse_json + try_variant_get:")
        res["df_resultado"].show(truncate=False)  # type: ignore[union-attr]
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
