# Exercícios — Capítulo 7: Junções (*joins*) sem medo

Resolva em `exercicios_cap07.py` e valide com:

```bash
uv run pytest capitulos/cap07_juncoes_sem_medo/tests -v
```

---

## 🟢 Aquecimento — Identificando registros órfãos com `left_anti`
Implemente `listar_vendas_sem_cadastro(df_vendas, df_clientes)`:
- Receba `df_vendas` (`id_venda`, `id_cliente`, `valor`) e `df_clientes` (`id_cliente`, `nome`).
- Retorne apenas as linhas de `df_vendas` cujo `id_cliente` **não existe** em `df_clientes` (usando `left_anti` e ordenando por `id_venda`).

## 🟡 Aplicação — Enriquecimento sem multiplicação de linhas
Implemente `enriquecer_vendas_seguro(df_vendas, df_clientes_hist)`:
- `df_clientes_hist` contém múltiplas versões por `id_cliente` diferenciadas por `data_atualizacao` (`id_cliente`, `uf`, `data_atualizacao`).
- Deduplique `df_clientes_hist` mantendo apenas o registro de `data_atualizacao` mais recente por `id_cliente` e faça `left` join com `df_vendas` sem perder nenhuma venda e garantindo que o número final de linhas seja igual ao de `df_vendas`. Retorne `id_venda`, `id_cliente`, `valor`, `uf` ordenado por `id_venda`.

## 🔴 Desafio — Preservar `LEFT JOIN` com filtro na direita e auditar cardinalidade
Um relatório precisa mostrar **todas** as vendas (`df_vendas`: `id_venda`, `id_cliente`, `valor`), trazendo a coluna `categoria_vip` de `df_clientes` (`id_cliente`, `categoria_vip`, `ativo`) **apenas quando `ativo == True`** (clientes inativos ou sem cadastro devem manter a venda na saída com `categoria_vip = None`).
**Seu desafio (problema aberto):** implemente `juntar_clientes_ativos_preservando_vendas(df_vendas, df_clientes)` sem que o filtro `ativo == True` descarte vendas no `left` join e devolva um dicionário com `"df_resultado"` (ordenado por `id_venda`, colunas `id_venda`, `valor`, `categoria_vip`) e `"soma_total"` (`float` igual à soma original de `df_vendas`).
