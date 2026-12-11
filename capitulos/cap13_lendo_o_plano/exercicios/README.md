# Exercícios — Capítulo 13: Lendo o plano de execução

Implemente as três funções em `exercicios_cap13.py` e valide no Windows nativo **ou** no contêiner Docker do livro:

```powershell
# Windows nativo:
uv run pytest capitulos/cap13_lendo_o_plano/tests -v

# Ou no Docker principal:
docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed uv run --no-sync pytest capitulos/cap13_lendo_o_plano/tests -v
```

---

## 🟢 Aquecimento — `inspecionar_otimizacoes_catalyst(df)`
1. Crie uma nova coluna `patrimonio_milhoes` dividindo `VL_PATRIM_LIQ` por `F.lit(1000) * F.lit(1000)` (*constant folding*).
2. Filtre `VL_PATRIM_LIQ >= 1_000_000_000.0` e selecione apenas `CNPJ_FUNDO_CLASSE` e `patrimonio_milhoes`.
3. Capture o plano em modo `"extended"` e em modo `"formatted"` (pode usar `capturar_plano` de `_comum_cap13` ou `redirect_stdout` com `df.explain(...)`).
4. Retorne `{"contem_parsed": bool, "contem_optimized": bool, "contem_physical": bool, "dobrou_constante": bool, "plano_formatted": str}`, verificando se `1000000` (ou `1000000.0` / `1.0E6`) aparece no plano otimizado.

---

## 🟡 Aplicação — `comparar_planos_filtro_limpo_vs_funcao(df, patrimonio_minimo)`
1. Monte `df_limpo` filtrando `F.col("VL_PATRIM_LIQ") >= F.lit(patrimonio_minimo)` e selecionando `CNPJ_FUNDO_CLASSE` e `VL_PATRIM_LIQ`.
2. Monte `df_funcao` filtrando `(F.col("VL_PATRIM_LIQ") + F.lit(0.0)) >= F.lit(patrimonio_minimo)` com a mesma seleção de colunas.
3. Capture o plano `"formatted"` de ambos e retorne `{"df_limpo": df_limpo, "df_funcao": df_funcao, "plano_limpo": str, "plano_funcao": str}`.

---

## 🔴 Desafio — `medir_coalescencia_aqe(spark, df)`
1. Guarde os valores atuais de `spark.sql.shuffle.partitions` e `spark.sql.adaptive.enabled` e garanta a restauração deles em um bloco `try ... finally`.
2. Com `spark.sql.shuffle.partitions = "100"` e `spark.sql.adaptive.enabled = "false"`, execute `df.groupBy("DT_COMPTC").agg(F.count("*").alias("n"))`, acione `.collect()` e meça `particoes_aqe_off = agg_off.rdd.getNumPartitions()` e a lista ordenada de linhas.
3. Agora ative `spark.sql.adaptive.enabled = "true"` (e `spark.sql.adaptive.coalescePartitions.enabled = "true"`), execute a mesma agregação, chame `.collect()` e meça `particoes_aqe_on = agg_on.rdd.getNumPartitions()`.
4. Retorne `{"particoes_aqe_off": int, "particoes_aqe_on": int, "reduziu_particoes": bool, "linhas_iguais": bool}`.
