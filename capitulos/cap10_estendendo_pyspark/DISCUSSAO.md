# Discussão — Capítulo 10: Estendendo o PySpark

## Resumo dos aprendizados executados
1. **Expressões nativas primeiro:** `F.regexp_replace`, `F.when` e aritmética de colunas executam 100% na JVM via Catalyst sem serialização Python e permitem *predicate pushdown* e poda de colunas.
2. **No Spark 4.2+/4.3, o `@udf` clássico já usa Arrow por padrão:** `spark.sql.execution.pythonUDF.arrow.enabled` vem `true` de fábrica, aproximando o `@udf` do lote colunar Arrow e separando-o do `@udf` legado com `arrow.enabled=false` (serialização linha a linha). Mesmo assim, qualquer UDF Python ainda atravessa o processo worker Python e impede otimizações do Catalyst.
3. **`@arrow_udf` e `@pandas_udf`:** quando código Python externo (SciPy, PyArrow Compute, scikit-learn) for indispensável, opere em lotes vetorizados colunares em C++/NumPy em vez de laços Python linha a linha.
4. **UDTF em Python (`@udtf`):** gera 0, 1 ou N linhas por entrada e integra-se diretamente em consultas SQL (`SELECT * FROM ...` ou `LATERAL`).
5. **Python Data Source API:** permite ler APIs JSON ou formatos proprietários diretamente via `spark.read.format(...)` com `partitions()` paralelizáveis e validação rigorosa do `schema()` em runtime (`DATA_SOURCE_RETURN_SCHEMA_MISMATCH`).
