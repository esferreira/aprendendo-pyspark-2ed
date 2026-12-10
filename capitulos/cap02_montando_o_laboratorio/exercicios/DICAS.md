# Dicas progressivas — Capítulo 2

---

## 🟢 Aquecimento (`criar_dataframe_cidades`)
- **Dica 1:** Passe uma lista de tuplas `[(cidade, uf, populacao), ...]` e a lista de nomes de colunas para `spark.createDataFrame(dados, ["cidade", "uf", "populacao"])`.

---

## 🟡 Aplicação (`resumo_ambiente_sessao`)
- **Dica 1:** `spark.conf.get("spark.sql.shuffle.partitions")` devolve uma `str`; converta para `int(...)`.
- **Dica 2:** Use `F.col("valor") >= 10` dentro de `.filter(...)` e finalize com `.count()`.

---

## 🔴 Desafio (`diagnosticar_sessao`)
- **Dica 1:** Em vez de tentar adivinhar atributos internos não documentados (como um falso `is_connect`), tente ler `spark.sparkContext` dentro de um bloco `try / except` ou verifique `type(spark).__module__`. No Spark Connect, acessar `spark.sparkContext` levanta exceção em tempo de execução (`PySparkNotImplementedError` / `NotImplementedError` / `AttributeError`).
- **Dica 2:** Para provar que o motor está vivo nos dois modos, crie um mini `DataFrame` com `spark.createDataFrame` e conte as linhas com `.count()`.
