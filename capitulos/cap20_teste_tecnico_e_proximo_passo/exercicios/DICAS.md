# Dicas — Capitulo 20 (O teste tecnico e o proximo passo)

## 🟢 Aquecimento (`top_n_por_categoria_com_empate`)
- Diferente de `row_number()`, `dense_rank()` mantem todos os produtos empatados no 2o lugar sem pular posicoes depois de um empate.
- Filtre valores negativos e `NULL` antes de ranquear.

## 🟡 Aplicacao (`enriquecer_sem_explosao_de_join`)
- Em entrevistas, pre-agregar a tabela de lookup (para garantir granularidade 1:1 com a chave do join) e aplicar `F.broadcast(...)` resolve em duas linhas tanto a explosao quanto o *shuffle* do lado direito.
- Remova `id_produto IS NULL` da dimensao antes do `left` join e use `F.coalesce("maior_desconto", F.lit(0.0))`.

## 🔴 Desafio (`construir_sessoes_de_usuario`)
- A funcao `sessionizar_cliques` em `_desafios_entrevista.py` mostra o padrao completo com `lag`, diferenca via `unix_timestamp` e soma acumulada na janela.
- Nunca esqueça `.partitionBy("id_usuario")` dentro de `Window`: omitir a particao mistura usuarios diferentes na mesma contagem de lacunas.
