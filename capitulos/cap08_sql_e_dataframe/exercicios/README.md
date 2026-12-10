# Exercícios — Capítulo 8: SQL e DataFrame: duas línguas, um motor

Resolva em `exercicios_cap08.py` e valide com:

```bash
uv run pytest capitulos/cap08_sql_e_dataframe/tests -v
```

---

## 🟢 Aquecimento — Consulta parametrizada segura em SQL
Implemente `filtrar_pedidos_sql_seguro(spark, df_pedidos, nome_regiao)`:
- Registre `df_pedidos` em uma visão temporária e execute uma consulta `spark.sql(..., args={"regiao": nome_regiao})` filtrando `regiao = :regiao` e `status == 'entregue'`.
- Retorne as colunas `id_pedido` e `valor_total` (`ROUND(quantidade * preco_unitario, 2)`), ordenado por `id_pedido`.

## 🟡 Aplicação — Reescrevendo consulta com SQL Pipe Syntax (`|>`)
Implemente `resumir_com_pipe_sql(spark, df_pedidos)`:
- Registre `df_pedidos` em uma visão temporária e use **SQL Pipe Syntax (`|>`)** (`FROM ... |> WHERE ... |> AGGREGATE ... |> ORDER BY ...`) para contar pedidos entregues (`qtd_entregues`) agrupados por `regiao`, ordenado por `regiao`.

## 🔴 Desafio — Equivalência comprovada entre Spark SQL e DataFrame API
Um colega aposta que "a versão SQL é mais rápida porque pula tradução de Python".
**Seu desafio (problema aberto):** implemente `provar_equivalencia_sql_df(spark, df_pedidos)` escrevendo **a mesma agregação** de faturamento de pedidos entregues por `categoria` (`categoria`, `faturamento` arredondado em 2 casas, ordenado por `categoria`) usando `DataFrame` API e `spark.sql`, e devolva um dicionário com `"planos_iguais"` (`bool`, comparando os planos físicos) e `"df_resultado"` (`DataFrame`).
