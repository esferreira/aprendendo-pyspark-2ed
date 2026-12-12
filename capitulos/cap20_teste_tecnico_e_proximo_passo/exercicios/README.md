# Exercicios — Capitulo 20 (O teste tecnico e o proximo passo)

Implemente as tres funcoes em `exercicios_cap20.py` seguindo o metodo dos 5 passos (esquema, nulidade, cardinalidade, movimento de dados e teste de borda).
Para validar:

```powershell
# No Windows nativo:
uv run pytest capitulos/cap20_teste_tecnico_e_proximo_passo/tests -v
uv run pytest capitulos/cap20_teste_tecnico_e_proximo_passo/tests --gabarito -v

# Ou no Docker principal:
docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed uv run --no-sync pytest capitulos/cap20_teste_tecnico_e_proximo_passo/tests -v
docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed uv run --no-sync pytest capitulos/cap20_teste_tecnico_e_proximo_passo/tests --gabarito -v
```

---

## 🟢 Aquecimento — `top_n_por_categoria_com_empate(df_vendas: DataFrame, n: int = 2) -> DataFrame`

Dado `df_vendas` (`categoria`, `produto`, `receita_str`):
1. Converta `receita_str` com `F.expr("try_cast(receita_str AS DECIMAL(10, 2))")` para coluna `receita`.
2. Descarte linhas com `receita` nula ou `<= 0`.
3. Aplique `Window.partitionBy("categoria").orderBy(F.col("receita").desc_nulls_last())` (sem incluir `produto` dentro da ordenacao da janela, para preservar empates de `receita`) com **`F.dense_rank()`** e mantenha apenas `posicao <= n`.
4. Devolva as colunas `["categoria", "produto", "receita", "posicao"]` ordenadas por `categoria`, `posicao`, `produto`.

---

## 🟡 Aplicacao — `enriquecer_sem_explosao_de_join(df_pedidos: DataFrame, df_promos: DataFrame) -> DataFrame`

Dado `df_pedidos` (`id_pedido`, `id_produto`, `qtd`, `preco`) e `df_promos` (`id_produto`, `codigo_promo`, `desconto`, contendo duplicatas e chave nula):
1. Filtre `df_promos` removendo `id_produto IS NULL` e pre-agregue por `id_produto` escolhendo `F.max("desconto").alias("maior_desconto")`.
2. Enriqueça `df_pedidos` via **`left` join com `F.broadcast(...)`** pela coluna `id_produto`, preenchendo `maior_desconto` nulo com `0.0`.
3. Calcule `valor_liquido = F.round(F.col("qtd") * F.col("preco") * (F.lit(1.0) - F.col("maior_desconto")), 2)`.
4. Preserve exatamente o numero de linhas original de `df_pedidos` ordenado por `id_pedido`.

---

## 🔴 Desafio — `construir_sessoes_de_usuario(df_cliques: DataFrame, limite_minutos: int = 30) -> DataFrame`

Dado `df_cliques` (`id_usuario`, `ts_clique`):
1. Para cada `id_usuario` ordenado por `ts_clique`, calcule a lacuna em minutos desde o clique anterior via `F.lag("ts_clique")`.
2. Abra uma nova sessao sempre que nao houver clique anterior ou quando `lacuna_min > limite_minutos` (lacuna exata de `30.0` min mantem a mesma sessao!).
3. Acumule `sessao_id` com `F.sum(...)` na janela ordenada e agregue por `("id_usuario", "sessao_id")` devolvendo `qtd_cliques`, `inicio_sessao` (`F.min("ts_clique")`) e `fim_sessao` (`F.max("ts_clique")`), ordenados por `id_usuario`, `sessao_id`.
