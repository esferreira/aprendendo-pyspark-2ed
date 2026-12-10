# Dicas progressivas — Capítulo 5

## 🟢 Aquecimento (`calcular_desconto_e_classe`)
- Crie `expr_bruto = F.round(F.col("quantidade") * F.col("preco_unitario"), 2)` e reuse essa expressão dentro de `F.when(expr_bruto >= 500, "Premium").otherwise("Padrao")` dentro de `.withColumns({...})`.

## 🟡 Aplicação (`ticket_medio_seguro`)
- `F.round(F.try_divide(F.col("receita"), F.col("qtd_vendas")), 2)` retorna `NULL` quando `qtd_vendas == 0` sem precisar desligar o modo ANSI.

## 🔴 Desafio (`converter_e_auditar_inteiros`)
- Em Spark SQL, `F.expr("try_cast(codigo_num AS INT)")` devolve `NULL` tanto para `"N/A"` quanto para estouro de 32 bits (`9999999999999`). Compare a coluna convertida com a entrada original (`isNotNull()`) usando uma única agregação condicional!
