"""Exemplo 1 do Cap. 17: Composicao de transformacoes puras com DataFrame.transform."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import DataFrame, SparkSession

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap17_producao_testes_e_plot.exemplos._pipeline_producao import (
    ConfigPipeline,
    calcular_receita_por_categoria,
    gerar_eventos_producao,
    limpar_pedidos_validos,
)


def executar_pipeline_puro(df_bruto: DataFrame, cfg: ConfigPipeline) -> DataFrame:
    """Compõe funcoes puras testaveis em memoria sem I/O nem efeitos colaterais."""
    return df_bruto.transform(limpar_pedidos_validos, valor_minimo=cfg.valor_minimo).transform(
        calcular_receita_por_categoria,
        taxa_imposto=cfg.taxa_imposto,
    )


def demonstrar_separacao_pura(spark: SparkSession) -> dict[str, object]:
    """Executa o mesmo pipeline puro com dois perfis de configuracao distintos."""
    df_bruto = gerar_eventos_producao(spark)
    cfg_dev = ConfigPipeline(ambiente="dev", taxa_imposto=0.10, valor_minimo=0.0)
    cfg_prod = ConfigPipeline(ambiente="prod", taxa_imposto=0.12, valor_minimo=10.0)

    linhas_dev = [
        {
            "categoria": r["categoria"],
            "qtd_pedidos": int(r["qtd_pedidos"]),
            "receita_liquida": float(r["receita_liquida"]),
        }
        for r in executar_pipeline_puro(df_bruto, cfg_dev).collect()
    ]
    linhas_prod = [
        {
            "categoria": r["categoria"],
            "qtd_pedidos": int(r["qtd_pedidos"]),
            "receita_liquida": float(r["receita_liquida"]),
        }
        for r in executar_pipeline_puro(df_bruto, cfg_prod).collect()
    ]
    return {"linhas_dev": linhas_dev, "linhas_prod": linhas_prod}


def main() -> None:
    spark = criar_sessao("cap17_ex01_puro", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_separacao_pura(spark)
        print(f"Pipeline puro (perfil dev, piso=0, imposto=10%)  : {res['linhas_dev']}")
        print(f"Pipeline puro (perfil prod, piso=10, imposto=12%): {res['linhas_prod']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
