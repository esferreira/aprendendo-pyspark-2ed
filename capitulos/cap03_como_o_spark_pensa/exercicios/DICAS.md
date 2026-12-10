# Dicas progressivas — Capítulo 3

Abra apenas o nível de dica de que precisar antes de ir para `../solucoes/solucoes_cap03.py`.

---

## 🟢 Aquecimento (`filtrar_pedidos_entregues_com_total`)
- **Dica 1:** Todas as operações pedidas (`filter`, `withColumn`, `select`) trabalham linha a linha dentro da mesma partição.
- **Dica 2:** Para arredondar para 2 casas decimais no PySpark sem UDF, use `F.round(F.col("quantidade") * F.col("preco_unitario"), 2)`.

---

## 🟡 Aplicação (`resumo_faturamento_por_regiao`)
- **Dica 1:** Você pode chamar diretamente a função do exercício 🟢 como primeiro passo para não repetir a lógica de filtragem.
- **Dica 2:** Encadeie `.groupBy("regiao").agg(...)` seguido de `.orderBy(F.desc("faturamento_total"))`, mantendo o retorno como `DataFrame`.

---

## 🔴 Desafio (`auditar_particoes_sul`)
- **Dica 1 (plano sem shuffle):** Para verificar se houve `Exchange` na etapa de filtragem, passe o `DataFrame` já filtrado (`df_pedidos.filter(F.col("regiao") == "Sul")`) para a função pública `plano_fisico(df_sul)` importada de `aprendendo_pyspark.diagnostico` e cheque `"Exchange" in plano`.
- **Dica 2 (pegadinha do Spark 4.3):** Se você tentar `df_sul.agg(F.countDistinct(F.spark_partition_id()))`, o Spark bloqueia porque `spark_partition_id()` é uma função não-determinística dentro de uma agregação (`AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION`). Materialize `id_particao` com `.withColumn(...)` e depois faça `.groupBy("id_particao").agg(F.count("*").alias("linhas")).collect()`.
- **Dica 3 (fechando o retorno):** O `.collect()` do `groupBy("id_particao")` traz no máximo **1 linha por partição** (quase nada de tráfego). A partir dessa pequena lista em Python, `len(...)` é o número de partições com dados e `sum(...)` é a contagem total!
