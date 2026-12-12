# Exercicios — Capitulo 18 (pandas API on Spark e MLlib)

Implemente as tres funcoes em `exercicios_cap18.py` seguindo os enunciados abaixo.
Para validar:

```powershell
# No Windows nativo:
uv run pytest capitulos/cap18_pandas_api_e_mllib/tests -v
uv run pytest capitulos/cap18_pandas_api_e_mllib/tests --gabarito -v

# Ou no Docker principal:
docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed uv run --no-sync pytest capitulos/cap18_pandas_api_e_mllib/tests -v
docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed uv run --no-sync pytest capitulos/cap18_pandas_api_e_mllib/tests --gabarito -v
```

---

## 🟢 Aquecimento — `resumir_com_indice_seguro(df_spark: DataFrame) -> dict[str, float]`

Converta `df_spark` para `pyspark.pandas` dentro de um contexto **`ps.option_context("compute.default_index_type", "distributed")`** (evitando a janela global de `sequence`), agrupe por `"segmento"`, calcule a media da coluna `"valor"` arredondada para `2` casas decimais, traga apenas o resumo agregado com `.to_pandas()` e devolva um dicionario `dict[str, float]` ordenado por chave (`{str(k): float(v)}`).

---

## 🟡 Aplicacao — `treinar_e_avaliar_churn(df_clientes: DataFrame) -> dict[str, object]`

A partir da tabela ja agregada por cliente (`segmento`, `canal`, `qtd_pedidos`, `ticket_medio`, `dias_inativo_medio`, `chamados_medio`, `label`):
1. Divida em `treino, teste = df_clientes.randomSplit([0.8, 0.2], seed=42)`.
2. Monte um **`Pipeline`** do `pyspark.ml` com os estagios em ordem:
   - `StringIndexer` em `"segmento"` (`segmento_idx`) e em `"canal"` (`canal_idx`), ambos com `handleInvalid="keep"`;
   - `OneHotEncoder` transformando `["segmento_idx", "canal_idx"]` em `["segmento_ohe", "canal_ohe"]`;
   - `VectorAssembler` juntando `["qtd_pedidos", "ticket_medio", "dias_inativo_medio", "chamados_medio", "segmento_ohe", "canal_ohe"]` em `"features_raw"`;
   - `StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True)`;
   - `LogisticRegression(featuresCol="features", labelCol="label", maxIter=25, regParam=0.01)`.
3. Ajuste o `Pipeline` **apenas no conjunto de `treino`**, gere `predicoes = modelo.transform(teste)`, avalie `areaUnderROC` e `accuracy`, e devolva `{"modelo": modelo, "auc_roc": round(auc, 4), "acuracia": round(acc, 4), "n_teste": teste.count()}`.

---

## 🔴 Desafio — `decidir_estrategia_e_modelar(df_eventos: DataFrame, limiar_linhas_locais: int = 10_000) -> dict[str, object]`

Implemente o fluxo completo da arquitetura **"Spark agrega → modelo escolhe escala"**:
1. Agregue `df_eventos` no Spark usando `agregar_features_clientes(df_eventos)`.
2. Conte `n_agregado = df_agg.count()` e divida com `randomSplit([0.8, 0.2], seed=42)`.
3. Se `n_agregado <= limiar_linhas_locais`:
   - Conduza apenas a tabela ja reduzida (`qtd_pedidos`, `ticket_medio`, `dias_inativo_medio`, `chamados_medio`, `label`) para pandas e treine localmente via **`treinar_logistica_numpy(...)`**.
   - Retorne `{"modo": "local_numpy", "n_agregado": n_agregado, "acuracia": res_np["acuracia_teste"]}`.
4. Caso contrario (`n_agregado > limiar_linhas_locais`):
   - Treine via `pyspark.ml.Pipeline` (`VectorAssembler` + `StandardScaler` + `LogisticRegression`) e avalie `accuracy` no teste.
   - Retorne `{"modo": "mllib_spark", "n_agregado": n_agregado, "acuracia": round(acc, 4)}`.
