# Exercícios — Capítulo 4: O DataFrame por dentro

Resolva em `exercicios_cap04.py` e valide com:

```bash
uv run pytest capitulos/cap04_dataframe_por_dentro/tests -v
```

---

## 🟢 Aquecimento — Contrato explícito de esquema (`StructType`)
Implemente `ler_pedidos_com_schema(spark, caminho_csv)`:
- Declare explicitamente o `StructType` para `pedidos_varejo.csv` (`id_pedido` string, `data_pedido` date, `id_cliente` string, `regiao` string, `categoria` string, `quantidade` integer, `preco_unitario` double, `status` string), sem usar `inferSchema=True`.
- Leia o arquivo CSV com `header=True` e retorne o `DataFrame`.

## 🟡 Aplicação — Limpando nulos disfarçados sem quebrar textos
Implemente `limpar_ceps_e_valores(df_bruto)`:
- Receba um `DataFrame` contendo as colunas `cep` (string), `categoria` (string) e `valor` (double).
- Converta strings vazias `""` ou `"N/A"` em `categoria` para `NULL` verdadeiro e preencha apenas `categoria` nula com `"Nao informado"` (sem preencher `valor` nulo com `0`!).
- Garanta que `cep` mantenha zeros à esquerda usando `F.lpad(F.trim(F.col("cep")), 8, "0")` quando não nulo.

## 🔴 Desafio — Diagnóstico de corrupção sem perder os registros bons
Você recebeu um arquivo CSV com separador `;` onde algumas linhas têm letras em uma coluna numérica ou número errado de colunas.
**Seu desafio (problema aberto):** implemente `separar_validos_e_corrompidos(spark, caminho_csv, esquema_com_corrupt)` lendo com `mode="PERMISSIVE"` e devolvendo um dicionário com `"qtd_validos"` (`int`) e `"qtd_corrompidos"` (`int`, linhas onde `_corrupt_record` não é nulo).
