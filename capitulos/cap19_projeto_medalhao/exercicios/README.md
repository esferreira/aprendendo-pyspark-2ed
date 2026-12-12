# Exercicios — Capitulo 19 (Projeto integrador: arquitetura medalhao ponta a ponta)

Implemente as tres funcoes em `exercicios_cap19.py` seguindo os enunciados abaixo.
Para validar:

```powershell
# No Windows nativo (executa 4 testes em memoria; pula apenas ex04 sem HADOOP_HOME):
uv run pytest capitulos/cap19_projeto_medalhao/tests -v
uv run pytest capitulos/cap19_projeto_medalhao/tests --gabarito -v

# Ou no Docker principal (executa todos os 5 testes, incluindo Parquet em disco do ex04):
docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed uv run --no-sync pytest capitulos/cap19_projeto_medalhao/tests -v
docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed uv run --no-sync pytest capitulos/cap19_projeto_medalhao/tests --gabarito -v
```

---

## 🟢 Aquecimento — `deduplicar_pedidos_mais_recentes(df_bronze: DataFrame) -> DataFrame`

Escreva uma funcao pura (`DataFrame -> DataFrame`) que receba `df_bronze` contendo multiplos eventos para o mesmo `id_pedido` e mantenha **apenas o registro mais recente**, ordenando a janela por `ts_atualizacao` decrescente (e `id_evento` decrescente como desempate) via `Window.partitionBy("id_pedido")` e `F.row_number()`. Remova a coluna auxiliar da janela antes de devolver o resultado.

---

## 🟡 Aplicacao — `separar_prata_e_quarentena(df_dedup: DataFrame, df_clientes: DataFrame) -> tuple[DataFrame, DataFrame]`

Dado `df_dedup` (ja deduplicado) e a dimensao `df_clientes`:
1. Padronize `categoria` (`F.initcap(F.trim("categoria_raw"))`) e `uf` (`F.upper(F.trim("uf_raw"))`).
2. Converta `qtd_str` para `INT` e `valor_unit_str` para **`DECIMAL(18, 2)`** com **`F.expr("try_cast(...)")`** para preservar precisao monetaria (Cap. 5) sem abortar o lote sob modo ANSI.
3. Enriqueça com **`df_dedup.join(F.broadcast(df_clientes), on="id_cliente", how="left")`**.
4. Separe em `(df_prata, df_quarentena)`:
   - Vai para `df_quarentena` (com coluna `motivo_rejeicao`: `"VALOR_INVALIDO"`, `"QTD_INVALIDA"` ou `"CLIENTE_INEXISTENTE"`) todo registro invalido ou com cliente inexistente;
   - Vai para `df_prata` todo registro valido, acrescentando `valor_total = (F.col("qtd") * F.col("valor_unit")).cast(DecimalType(18, 2))` e selecionando exatamente as colunas de `SCHEMA_PRATA`.

---

## 🔴 Desafio — `executar_medalhao_ponta_a_ponta(df_raw: DataFrame, df_clientes: DataFrame, cfg: ConfigMedalhao, logger: logging.Logger) -> dict[str, object]`

Orquestre a esteira completa de ponta a ponta reaproveitando as funcoes puras (`ingerir_bronze`, `deduplicar_pedidos_recentes`, `refinar_prata_e_quarentena`, `agregar_ouro_faturamento`, `reconciliar_e_registrar_lote`), valide `SCHEMA_PRATA` e `SCHEMA_OURO` com `assertSchemaEqual(..., ignoreNullable=True)`, e devolva `{"df_prata": ..., "df_quarentena": ..., "df_ouro": ..., "reconciliacao": ...}`.
