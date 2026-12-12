# Dicas — Capítulo 17

- **Verde:** filtre com `(F.col("status") == F.lit("PAGO")) & (F.col("valor") >= F.lit(float(valor_minimo)))` e aplique `F.upper(F.trim(...))` em `uf` e `F.trim(...)` em `categoria`.
- **Amarelo:** reutilize `limpar_pedidos_validos` e `calcular_receita_por_categoria` (de `exemplos._pipeline_producao`) via `.transform(...)`, depois importe `assertSchemaEqual` e `assertDataFrameEqual` de `pyspark.testing`.
- **Vermelho:** se `logger` vier `None`, crie `logging.getLogger("cap17.exercicio")`; salve `fig.to_html(include_plotlyjs="cdn")` em `pasta_saida / "grafico_job.html"` com `.write_text(..., encoding="utf-8")`.
