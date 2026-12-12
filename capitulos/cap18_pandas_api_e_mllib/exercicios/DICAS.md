# Dicas — Capitulo 18 (pandas API on Spark e MLlib)

## 🟢 Aquecimento (`resumir_com_indice_seguro`)
- Importe `import pyspark.pandas as ps`.
- Use `with ps.option_context("compute.default_index_type", "distributed"):` envolvendo a chamada `df_spark.pandas_api()`.
- Lembre que apos `groupby("segmento")["valor"].mean().round(2)`, a `Series` tem pouquissimas linhas (uma por segmento), entao `.sort_index().to_pandas()` traz apenas esses agregados.

## 🟡 Aplicacao (`treinar_e_avaliar_churn`)
- Nunca chame `.fit(...)` no DataFrame completo antes do `randomSplit`: o `Pipeline.fit(treino)` garante que o `StringIndexer` e o `StandardScaler` aprendam estatisticas apenas da particao de treino.
- Use `BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")` e `MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="accuracy")`.

## 🔴 Desafio (`decidir_estrategia_e_modelar`)
- A funcao `agregar_features_clientes` e `treinar_logistica_numpy` ja estao prontas em `capitulos.cap18_pandas_api_e_mllib.exemplos._comum_cap18`.
- Repare que o mesmo algoritmo recebe apenas um limiar configuravel (`limiar_linhas_locais`) para decidir se a tabela pos-agregacao cabe confortavelmente em um no unico (`local_numpy`) ou exige treino distribuido (`mllib_spark`).
