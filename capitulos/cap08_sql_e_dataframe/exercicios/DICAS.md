# Dicas progressivas — Capítulo 8

## 🟢 Aquecimento (`filtrar_pedidos_sql_seguro`)
- Use `df_pedidos.createOrReplaceTempView("vw_pedidos_cap08_aq")` e passe `args={"regiao": nome_regiao}` no `spark.sql(...)`. Nunca use f-string na cláusula `WHERE`!

## 🟡 Aplicação (`resumir_com_pipe_sql`)
- Estrutura básica do Spark 4 Pipe Syntax:
  `FROM vw_pedidos_cap08_pipe |> WHERE status = 'entregue' |> AGGREGATE COUNT(*) AS qtd_entregues GROUP BY regiao |> ORDER BY regiao`

## 🔴 Desafio (`provar_equivalencia_sql_df`)
- Use `normalizar_plano(plano_fisico(df_api, modo="simple")) == normalizar_plano(plano_fisico(df_sql, modo="simple"))` do módulo `aprendendo_pyspark.diagnostico` (garanta nomes de colunas e expressões idênticas; `normalizar_plano` remove apenas os sufixos internos `#id` e `plan_id=`).
