# Exercícios — Capítulo 2: Montando o laboratório

Resolva as funções em `exercicios_cap02.py` e valide suas respostas dentro de `repositorio/` com:

```bash
uv run pytest capitulos/cap02_montando_o_laboratorio/tests -v
```

Travou em algum passo? Consulte [`DICAS.md`](DICAS.md) antes de abrir `solucoes/solucoes_cap02.py`.

---

## 🟢 Aquecimento — Criar sessão local e listar cidades

Implemente `criar_dataframe_cidades(spark)`:
- Receba uma `SparkSession` já aberta e retorne um `DataFrame` com as colunas `cidade`, `uf` e `populacao` contendo exatamente 3 cidades brasileiras à sua escolha (com tipos compatíveis: texto, texto, inteiro).

---

## 🟡 Aplicação — Filtrar por configuração de sessão e verificar modo

Implemente `resumo_ambiente_sessao(spark)`:
- Leia diretamente da `spark` (sem usar APIs privadas `_jdf` ou atributos inexistentes) e retorne um dicionário Python com:
  - `"versao_spark"` (`str`): valor de `spark.version`;
  - `"particoes_shuffle"` (`int`): valor inteiro da configuração `"spark.sql.shuffle.partitions"`;
  - `"contagem_teste"` (`int`): contagem obtida ao filtrar um pequeno `DataFrame` de teste criado a partir de `[("A", 10), ("B", 25), ("C", 5)]` (colunas `["grupo", "valor"]`) mantendo apenas `valor >= 10`.

---

## 🔴 Desafio — Diagnóstico portátil para Classic ou Connect

Você precisa escrever uma função `diagnosticar_sessao(spark)` para rodar em notebooks locais (modo clássico) **e** futuramente no Databricks *Serverless* ou Spark Connect, sem quebrar quando `spark.sparkContext` estiver indisponível.

**Contrato mínimo exigido pelos testes:**
- Retorne um dicionário com pelo menos as chaves:
  - `"versao"` (`str`): `spark.version`;
  - `"modo"` (`str`): `"connect"` se `sparkContext` não puder ser acessado, ou `"classico"` se existir;
  - `"linhas_validacao"` (`int`): deve executar uma operação real em `DataFrame` (ex.: soma ou contagem) e retornar o resultado positivo sem usar `.rdd` nem `_jdf`.
