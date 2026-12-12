# Exercícios do Capítulo 16 — PySpark no Databricks

Implemente as três funções em `exercicios_cap16.py` e valide localmente ou no Docker:
`uv run pytest capitulos/cap16_pyspark_no_databricks/tests -v`

*(Observação: no Windows nativo sem `HADOOP_HOME`, apenas o teste do exemplo `ex03` de Spark Declarative Pipelines em disco é pulado; os demais `5` testes, incluindo todos os seus 3 exercícios, executam normalmente no Windows e no Docker!)*

1. 🟢 **Verde — `resolver_destino_ambiente(ambiente, catalogo, esquema, volume, tabela, subcaminho, pasta_local)`:**  
   Use `ConfigAmbiente` (de `exemplos._comum_cap16`) para validar identificadores Unity Catalog e devolver `{"tabela": "<catalogo>.<esquema>.<tabela>", "caminho": "/Volumes/..." ou caminho local}` conforme `ambiente` (`"databricks"` vs. `"local"`).

2. 🟡 **Amarelo — `transformacao_portatil_serverless(df, taxa_imposto=0.1, uf_filtro=None)`:**  
   Escreva uma transformação pura usando apenas a API DataFrame (compatível com Spark Connect e computação *serverless* — sem `.rdd` nem `sparkContext`): se `uf_filtro` for informado, filtre `uf == uf_filtro`; mantenha apenas `pago == True`; calcule `valor_liquido = F.round(F.col("valor") * F.lit(1.0 - taxa_imposto), 2)`; agrupe por `"categoria"` calculando `qtd_pedidos = F.count("*")` e `receita_liquida = F.round(F.sum("valor_liquido"), 2)`; ordene por `"categoria"`.

3. 🔴 **Desafio — `auditar_e_parametrizar_job(df, overrides=None, dbutils_obj=None)`:**  
   Monte um ponto de entrada portátil para notebooks e *Lakeflow Jobs*: resolva `"ambiente"` (padrão `"local"`), `"catalogo"` (`"spark_catalog"`), `"esquema"` (`"vendas"`), `"volume"` (`"arquivos_brutos"`) e `"uf"` (`"TODAS"`) respeitando a precedência `overrides -> variável de ambiente -> dbutils_obj.widgets -> padrão` (via `obter_parametro`); gere `tabela_destino = "<catalogo>.<esquema>.resumo_job"` e `caminho_entrada` para `"pedidos/entrada.json"` via `ConfigAmbiente`; execute a lógica portátil filtrando `"uf"` (quando diferente de `"TODAS"`) e devolva `{"tabela_destino": ..., "caminho_entrada": ..., "resumo_linhas": [...]}`.
