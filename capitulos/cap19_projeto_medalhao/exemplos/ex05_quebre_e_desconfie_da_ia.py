"""Exemplo 5 do Cap. 19: Quebre de proposito (ANSI/Inner Join + Reconciliacao/Sem dedup) + Desconfie da IA."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession, functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap19_projeto_medalhao.exemplos._medalhao_core import (
    ConfigMedalhao,
    deduplicar_pedidos_recentes,
    gerar_dimensao_clientes,
    reconciliar_e_registrar_lote,
)


def executar_quebras_e_ia(spark: SparkSession) -> dict[str, object]:
    """Reproduz 3 quebras tipicas (ANSI, inner join pego pela reconciliacao, sem dedup) e dropDuplicates."""
    df_clientes = gerar_dimensao_clientes(spark, n_clientes=10)
    df_toy = spark.createDataFrame(
        [
            ("PED-01", 1, "CLI-0001", "100.0", "2026-06-15T09:00:00Z"),
            ("PED-01", 2, "CLI-0001", "250.0", "2026-06-15T12:00:00Z"),  # atualizacao mais recente
            ("PED-02", 3, "CLI-0002", "ERRO_VALOR", "2026-06-15T12:00:00Z"),
            ("PED-03", 4, "CLI-9999", "80.0", "2026-06-15T12:00:00Z"),  # cliente orfao
        ],
        schema=["id_pedido", "id_evento", "id_cliente", "valor_str", "ts_atualizacao"],
    )

    # 1A) Quebre: usar .cast('decimal(18,2)') sem try_cast em lote com 'ERRO_VALOR' sob ANSI 4.3
    erro_ansi_cast = ""
    try:
        df_toy.withColumn("valor", F.col("valor_str").cast("decimal(18, 2)")).collect()
    except Exception as exc:
        erro_ansi_cast = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"

    # 1B) Quebre: trocar left join + Quarentena por inner join -> reconciliacao barra a perda silenciosa!
    df_dedup_toy = deduplicar_pedidos_recentes(df_toy)  # 3 pedidos distintos (PED-01, PED-02, PED-03)
    n_dedup_toy = int(df_dedup_toy.count())
    n_apos_inner = int(df_dedup_toy.join(df_clientes, on="id_cliente", how="inner").count())  # perde PED-03 -> 2
    # Se o script com inner join classificar apenas PED-02 como VALOR_INVALIDO (1 em Quarentena) e 1 valido na Prata:
    n_prata_inner = 1
    n_quarentena_inner = 1
    erro_reconciliacao_inner = ""
    try:
        reconciliar_e_registrar_lote(
            n_bronze=4,
            n_dedup=n_dedup_toy,
            n_prata=n_prata_inner,
            n_quarentena=n_quarentena_inner,
            cfg=ConfigMedalhao(ambiente="test", lote_id="toy-inner"),
        )
    except AssertionError as exc:
        erro_reconciliacao_inner = f"{type(exc).__name__}: {exc}"

    # 1C) Quebre: somar PED-01 sem deduplicar (soma 100 + 250 = 350 em vez de 250)
    receita_ped01_sem_dedup = float(
        df_toy.filter(F.col("id_pedido") == "PED-01")
        .agg(F.sum(F.expr("try_cast(valor_str AS DECIMAL(18, 2))")))
        .first()[0]
    )

    # 2) Desconfie da IA: dropDuplicates(["id_pedido"]) com primeiro registro mais antigo
    df_ordenado_antigo_primeiro = df_toy.filter("id_pedido = 'PED-01'").orderBy("ts_atualizacao").coalesce(1)
    valor_ia_dropdup = float(
        df_ordenado_antigo_primeiro.dropDuplicates(["id_pedido"]).select("valor_str").first()[0]
    )

    # Versao auditada: Window ordenada por ts_atualizacao DESC sempre escolhe a atualizacao recente (250.0)
    df_auditado = deduplicar_pedidos_recentes(df_ordenado_antigo_primeiro)
    valor_auditado = float(df_auditado.select("valor_str").first()[0])

    return {
        "erro_ansi_cast": erro_ansi_cast,
        "n_dedup_toy": n_dedup_toy,
        "n_apos_inner": n_apos_inner,
        "erro_reconciliacao_inner": erro_reconciliacao_inner,
        "receita_ped01_sem_dedup": receita_ped01_sem_dedup,
        "valor_ia_dropdup": valor_ia_dropdup,
        "valor_auditado": valor_auditado,
    }


def main() -> None:
    spark = criar_sessao("cap19_ex05_quebre_ia", master="local[2]", particoes_shuffle=2)
    try:
        res = executar_quebras_e_ia(spark)
        print("1) Quebre de proposito:")
        print(f"   .cast('decimal(18,2)') sob ANSI -> {res['erro_ansi_cast']}")
        print(
            f"   inner join silencioso           -> restaram {res['n_apos_inner']} de {res['n_dedup_toy']} pedidos "
            f"(CLI-9999 sumiu)"
        )
        print(f"   Reconciliacao captura a perda   -> {res['erro_reconciliacao_inner']}")
        print(f"   Ouro sem deduplicacao           -> PED-01 somou {res['receita_ped01_sem_dedup']} (correto=250.0)")
        print("2) Desconfie da IA (dropDuplicates sem ordem vs Window ts_atualizacao DESC):")
        print(f"   IA (dropDuplicates)             -> manteve valor_str={res['valor_ia_dropdup']} (antigo!)")
        print(f"   Auditada (Window DESC)          -> manteve valor_str={res['valor_auditado']} (mais recente!)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
