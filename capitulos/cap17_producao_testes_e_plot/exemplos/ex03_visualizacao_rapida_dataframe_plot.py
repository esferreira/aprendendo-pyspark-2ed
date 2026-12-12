"""Exemplo 3 do Cap. 17: Exploracao visual nativa com DataFrame.plot no Spark 4.3."""

from __future__ import annotations

from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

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

    # Demonstra o corte silencioso de bar/barh/pie com limit(max_rows + 1) sem ordenar
    schema_6cat = StructType(
        [
            StructField("categoria", StringType(), False),
            StructField("receita", DoubleType(), False),
        ]
    )
    dados_6cat = [
        ("Cat_01", 100.0),
        ("Cat_02", 150.0),
        ("Cat_03", 200.0),
        ("Cat_04", 400.0),
        ("Cat_05", 800.0),
        ("Cat_06", 1200.0),
    ]
    df_6cat = spark.createDataFrame(dados_6cat, schema=schema_6cat).coalesce(1)
    total_categorias = df_6cat.count()

    valor_anterior = spark.conf.get("spark.sql.pyspark.plotting.max_rows")
    try:
        spark.conf.set("spark.sql.pyspark.plotting.max_rows", "3")
        fig_trunc = df_6cat.plot.bar(x="categoria", y="receita", title="Sem ordenar (max_rows=3)")
        fig_ord = (
            df_6cat.orderBy(F.desc("receita"))
            .limit(3)
            .plot.bar(x="categoria", y="receita", title="Agregado e ordenado (Top 3)")
        )
    finally:
        spark.conf.set("spark.sql.pyspark.plotting.max_rows", valor_anterior)

    categorias_truncadas = [str(v) for v in fig_trunc.data[0].x]
    receitas_truncadas = [float(v) for v in fig_trunc.data[0].y]
    categorias_top3 = [str(v) for v in fig_ord.data[0].x]
    receitas_top3 = [float(v) for v in fig_ord.data[0].y]
    truncado = len(categorias_truncadas) < total_categorias

    return {
        "max_rows_plot": str(max_rows_plot),
        "tipo_figura": f"{type(fig_bar).__module__}.{type(fig_bar).__name__}",
        "categorias_bar": categorias,
        "receitas_bar": receitas,
        "traces_hist": len(fig_hist.data),
        "html_salvo": arquivo_html.exists(),
        "html_bytes": arquivo_html.stat().st_size,
        "total_categorias_teste": total_categorias,
        "categorias_truncadas": categorias_truncadas,
        "receitas_truncadas": receitas_truncadas,
        "truncado_sem_ordenar": truncado,
        "categorias_top3_ordenado": categorias_top3,
        "receitas_top3_ordenado": receitas_top3,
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
        print("Corte silencioso com max_rows=3 em 6 categorias:")
        print(f"  Sem orderBy (primeiras 3 da varredura): {res['categorias_truncadas']} -> {res['receitas_truncadas']}")
        if res["truncado_sem_ordenar"]:
            print(
                f"  [AVISO] Grafico parcial! df.plot.bar aplicou limit(3+1): exibiu 3 de {res['total_categorias_teste']} categorias e escondeu Cat_04..Cat_06 sem lancar erro."
            )
        print(f"  Com orderBy(desc).limit(3) antes      : {res['categorias_top3_ordenado']} -> {res['receitas_top3_ordenado']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
