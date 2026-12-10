# Exercícios — Capítulo 10: Estendendo o PySpark

Resolva em `exercicios_cap10.py` e valide com:

```powershell
uv run pytest capitulos/cap10_estendendo_pyspark/tests -v
```

---

## 🟢 Aquecimento — Substituir `@udf` desnecessária por expressão nativa
Implemente `converter_udf_em_nativa(df_fundos)`:
- Receba um DataFrame com as colunas `cnpj` (`STRING`) e `vl_patrimonio` (`DOUBLE`).
- Sem usar `@udf`, produza apenas com funções nativas de `pyspark.sql.functions`:
  - `cnpj_limpo`: apenas os dígitos de `cnpj` usando `F.regexp_replace(..., r"\D", "")`;
  - `faixa_pl`: `"ALTO"` quando `vl_patrimonio >= 10_000_000.0`, `"PADRAO"` nos demais casos.
- Retorne `cnpj_limpo` e `faixa_pl`, ordenado por `cnpj_limpo`.

## 🟡 Aplicação — Construir uma `@arrow_udf` vetorizada
Implemente `criar_arrow_udf_score()`:
- Devolva uma função decorada com `@F.arrow_udf("double")` que receba dois arrays do PyArrow (`valor_a: pa.Array, valor_b: pa.Array`) e devolva um `pa.Array` de `float64`:
  - Quando `valor_a > valor_b`, calcule `round((valor_a - valor_b) * 0.15, 2)` usando `pyarrow.compute` (`pc`);
  - Caso contrário, retorne `0.0`.

## 🔴 Desafio — UDTF + Python Data Source integrados no mesmo pipeline
Implemente `registrar_e_executar_extensoes(spark, caminho_jsonl)`:
- Registre uma UDTF Python chamada `"desdobrar_tags"` (`@F.udtf(returnType="tag: string")`) que receba uma string de tags separadas por vírgula (ex.: `"spark, delta , python"`), remova espaços ao redor de cada item e gere uma linha por tag não vazia.
- Registre um **Python Data Source** de nome `"catalogo_jsonl"` (`DataSource` + `DataSourceReader`) que leia linhas JSONL (`{"id": ..., "categoria": ...}`) do arquivo passado em `.option("path", ...)`, com schema `"id INT, categoria STRING"`.
- Retorne um dicionário com:
  - `"df_fonte"`: DataFrame lido via `spark.read.format("catalogo_jsonl").option("path", str(caminho_jsonl)).load().orderBy("id")`;
  - `"df_tags"`: resultado de `spark.sql("SELECT * FROM desdobrar_tags('spark, delta , python')").orderBy("tag")`.
