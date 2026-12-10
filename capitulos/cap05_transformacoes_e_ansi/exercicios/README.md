# Exercícios — Capítulo 5: Transformações essenciais e modo ANSI

Resolva em `exercicios_cap05.py` e valide com:

```bash
uv run pytest capitulos/cap05_transformacoes_e_ansi/tests -v
```

---

## 🟢 Aquecimento — Expressões de coluna e `when`/`otherwise`
Implemente `calcular_desconto_e_classe(df_itens)`:
- Receba um `DataFrame` com `id`, `quantidade` (int) e `preco_unitario` (double).
- Em uma única chamada de `.withColumns({...})` ou `.select(...)`, adicione:
  - `total_bruto`: `round(quantidade * preco_unitario, 2)`
  - `categoria_valor`: `"Premium"` se `total_bruto >= 500`, senão `"Padrao"`.

## 🟡 Aplicação — Divisão segura mantendo o modo ANSI ativo
Implemente `ticket_medio_seguro(df_vendas)`:
- Receba um `DataFrame` com `vendedor`, `receita` (double) e `qtd_vendas` (int), onde `qtd_vendas` pode ser `0`.
- Sem desligar `spark.sql.ansi.enabled`, adicione a coluna `ticket_medio` usando `F.try_divide` arredondado em 2 casas decimais e a coluna booleana `sem_vendas` (`qtd_vendas == 0`).

## 🔴 Desafio — Limpando e auditando lote misto sob ANSI
Você recebe strings sujas em `codigo_num` (ex.: `"42"`, `"N/A"`, `"9999999999999"`). Para o Spark sob ANSI, tanto texto não numérico quanto texto de um número que excede `INT` (32 bits) disparam **`CAST_INVALID_INPUT`** ao tentar `.cast("int")` *(já converter um `BIGINT` numérico para `INT` gera **`CAST_OVERFLOW`**, enquanto contas como `+` e `*` disparam **`ARITHMETIC_OVERFLOW`**)*.
**Seu desafio (problema aberto):** implemente `converter_e_auditar_inteiros(df_entrada)` sem desligar o modo ANSI, retornando um dicionário com `"convertidos_validos"` (`int`, quantas linhas viraram `INT` válido com `try_cast`) e `"descartados"` (`int`, quantas linhas não nulas falharam na conversão).
