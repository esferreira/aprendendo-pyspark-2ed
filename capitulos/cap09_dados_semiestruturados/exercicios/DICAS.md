# Dicas — Capítulo 9

## 🟢 Aquecimento (`achatar_municipios_ibge`)
- Chaves JSON com hífen (`regiao-imediata`, `regiao-intermediaria`) precisam de crase (`` `...` ``) dentro de `F.col(...)` para o parser SQL não interpretar o hífen como subtração.
- Use `.alias(...)` em cada expressão e `.orderBy("id_municipio")` no final.

## 🟡 Aplicação (`calcular_totais_com_hof`)
- `F.aggregate("itens", F.lit(0.0), lambda acc, x: acc + (x["preco"] * x["qtd"]))` soma o array diretamente em memória JVM, linha por linha, sem duplicar linhas nem perder arrays vazios.
- Quando `itens` é `NULL`, `aggregate` e `filter` retornam `NULL`; envolva com `F.coalesce(..., F.lit(0.0))` e `F.coalesce(..., F.array())` antes de `F.size(...)`.

## 🔴 Desafio (`auditar_webhooks_variant`)
- `F.parse_json` lança erro no primeiro JSON inválido em modo ANSI; `F.try_parse_json` transforma JSON inválido em `NULL` na coluna `VARIANT`.
- Use `F.try_variant_get(col_v, "$.pagamento.valor", "DOUBLE")` para converter tanto números quanto strings numéricas válidas sem falhar quando o campo estiver ausente ou incompatível.
