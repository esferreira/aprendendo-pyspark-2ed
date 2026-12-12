"""Exemplo 3 do Cap. 17: Exploracao visual nativa com DataFrame.plot no Spark 4.3."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap17_producao_testes_e_plot.exemplos._pipeline_producao import (
    ConfigPipeline,
    gerar_eventos_producao,
    limpar_pedidos_validos,
)
from capitulos.cap17_producao_testes_e_plot.exemplos.ex01_separacao_transformacoes_puras import (
    executar_pipeline_puro,
)


def demonstrar_dataframe_plot(spark: SparkSession, pasta_saida: Path) -> dict[str, object]:
    """Gera figuras Plotly diretamente via df.plot.bar e df.plot.hist sem collect manual."""
    max_rows_plot = spark.conf.get("spark.sql.pyspark.plotting.max_rows")
    df_bruto = gerar_eventos_producao(spark)
    df_limpo = limpar_pedidos_validos(df_bruto, valor_minimo=0.0)
    df_resumo = executar_pipeline_puro(df_bruto, ConfigPipeline())

    fig_bar = df_resumo.plot.bar(
        x="categoria",
        y="receita_liquida",
        title="Receita liquida por categoria (Spark 4.3 DataFrame.plot)",
    )
    fig_hist = df_limpo.plot.hist(
        column="valor",
        bins=4,
        title="Distribuicao dos pedidos pagos",
    )

    pasta_saida.mkdir(parents=True, exist_ok=True)
    arquivo_html = pasta_saida / "grafico_receita.html"
    arquivo_html.write_text(fig_bar.to_html(include_plotlyjs="cdn"), encoding="utf-8")

    trace = fig_bar.data[0]
    categorias = [str(v) for v in trace.x]
    receitas = [float(v) for v in trace.y]
    return {
        "max_rows_plot": str(max_rows_plot),
        "tipo_figura": f"{type(fig_bar).__module__}.{type(fig_bar).__name__}",
        "categorias_bar": categorias,
        "receitas_bar": receitas,
        "traces_hist": len(fig_hist.data),
        "html_salvo": arquivo_html.exists(),
        "html_bytes": arquivo_html.stat().st_size,
    }


def main() -> None:
    pasta = RAIZ_REPO / "saidas" / "cap17"
    spark = criar_sessao("cap17_ex03_plot", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_dataframe_plot(spark, pasta)
        print(f"spark.sql.pyspark.plotting.max_rows : {res['max_rows_plot']}")
        print(f"Objeto retornado por df.plot.bar    : {res['tipo_figura']}")
        print(f"Eixo X (categorias)                 : {res['categorias_bar']}")
        print(f"Eixo Y (receita_liquida)            : {res['receitas_bar']}")
        print(f"Traces no histograma (df.plot.hist) : {res['traces_hist']}")
        print(f"HTML interativo gerado?             : {res['html_salvo']} ({res['html_bytes']} bytes)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
