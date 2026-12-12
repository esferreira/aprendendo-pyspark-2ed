# Roteiro reproduzivel na Databricks Free Edition (Cap. 16)

Esta pasta guarda exatamente os dois artefatos executados na **Databricks Free Edition** no Capitulo 16:

- `cap16_simulacao_livro.py` — notebook no formato-fonte do Databricks (`# Databricks notebook source` com 3 celulas separadas por `# COMMAND ----------`).
- `valida_ouro.sql` — consulta SQL executada na segunda tarefa do Lakeflow Job (`cap16_job_medalhao`).

## Como reproduzir passo a passo na sua conta gratuita

1. No menu esquerdo da Databricks Free Edition, clique em **Workspace**, abra o menu do canto superior direito e escolha **Import**.
2. Envie o arquivo `cap16_simulacao_livro.py` desta pasta.
3. No topo direito do notebook importado, selecione **Serverless** como computacao e clique em **Run all** (nesta simulacao, `uf = SP` e apenas lido e impresso pelo widget na Celula 3, sem filtrar `resumo_pedidos`, que agrega os pedidos pagos de `SP` e `RJ`).
4. Confira os objetos criados clicando em **Catalog** no menu esquerdo (`workspace > aprendendo_pyspark > Tables > resumo_pedidos` e `Volumes > landing`).
5. No **SQL Editor** (menu esquerdo), crie e salve uma consulta chamada `valida_ouro` com o conteudo de `valida_ouro.sql` (ou importe `valida_ouro.sql` no **Workspace**). Em seguida, clique em **Jobs & Pipelines** -> **Create Job**, nomeie como `cap16_job_medalhao` e configure duas tarefas:
   - **Tarefa 1 (`ingere_e_filtra`):** tipo *Notebook*, apontando para `cap16_simulacao_livro`, computacao **Serverless**, adicionando parametro **Key=`uf`**, **Value=`SP`**.
   - **Tarefa 2 (`valida_ouro`):** **Type: `SQL`**, **SQL task: `Query`** selecionando a consulta salva `valida_ouro` (ou **SQL task: `File`** apontando para `valida_ouro.sql` importado no Workspace), sobre **Serverless Starter Warehouse**, dependendo de `ingere_e_filtra` (`All succeeded`).
6. Clique em **Run now** para executar o grafo e acompanhar o status **Succeeded** na aba **Runs**.
