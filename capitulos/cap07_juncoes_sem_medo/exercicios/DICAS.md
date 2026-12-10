# Dicas progressivas — Capítulo 7

## 🟢 Aquecimento (`listar_vendas_sem_cadastro`)
- `df_vendas.join(df_clientes, on="id_cliente", how="left_anti").orderBy("id_venda")`.

## 🟡 Aplicação (`enriquecer_vendas_seguro`)
- Crie uma janela `Window.partitionBy("id_cliente").orderBy(F.desc("data_atualizacao"))`, filtre `row_number == 1` em `df_clientes_hist` e use `.join(..., on="id_cliente", how="left")`.

## 🔴 Desafio (`juntar_clientes_ativos_preservando_vendas`)
- Filtre `df_clientes.filter(F.col("ativo") == True)` **antes** de chamar `.join(..., how="left")` (nunca depois do join!). Se `df_clientes` puder repetir `id_cliente` ativo, garanta chave única antes.
