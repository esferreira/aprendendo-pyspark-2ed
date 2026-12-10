# Dicas progressivas — Capítulo 6

## 🟢 Aquecimento (`resumir_vendas_por_regiao`)
- Filtre `status == "entregue"` e use `.groupBy("regiao").agg(F.count("*").alias("qtd_pedidos"), F.round(F.sum(F.col("quantidade") * F.col("preco_unitario")), 2).alias("faturamento")).orderBy("regiao")`.

## 🟡 Aplicação (`ultimo_pedido_com_variacao`)
- Crie duas janelas particionadas por `id_cliente`: uma crescente em `data_pedido` para `F.lag("valor", 1).over(j_asc)` e outra decrescente (`F.desc("data_pedido")`) para `F.row_number().over(j_desc) == 1`.

## 🔴 Desafio (`calcular_media_movel_3`)
- Use `Window.partitionBy("cnpj").orderBy("data").rowsBetween(-2, 0)` e aplique `F.round(F.avg("patrimonio").over(janela), 2)`.
