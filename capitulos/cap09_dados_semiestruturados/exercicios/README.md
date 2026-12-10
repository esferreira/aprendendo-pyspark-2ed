# Exercícios — Capítulo 9: Dados bagunçados e semiestruturados

Resolva em `exercicios_cap09.py` e valide com:

```powershell
uv run pytest capitulos/cap09_dados_semiestruturados/tests -v
```

---

## 🟢 Aquecimento — Achatar STRUCTs aninhados (inclusive chaves com hífen)
Implemente `achatar_municipios_ibge(df_municipios)`:
- Receba um DataFrame com a árvore aninhada do IBGE (`id`, `nome`, `microrregiao.nome`, `microrregiao.mesorregiao.UF.sigla` e `` `regiao-imediata`.`regiao-intermediaria`.nome ``).
- Retorne as colunas `id_municipio`, `municipio`, `microrregiao`, `uf`, `regiao_intermediaria`, ordenado por `id_municipio`.

## 🟡 Aplicação — Somar e filtrar arrays sem `explode` usando HOFs
Implemente `calcular_totais_com_hof(df_pedidos)`:
- Receba um DataFrame com `id_pedido` e `itens` (`ARRAY<STRUCT<categoria: STRING, preco: DOUBLE, qtd: INT>>`), podendo conter arrays vazios `[]` ou `NULL`.
- Sem usar `explode`, calcule com Higher-Order Functions (`filter` e `aggregate`):
  - `total_bruto`: soma de `preco * qtd` arredondada para 2 casas decimais (`0.0` quando `itens` for vazio ou `NULL`);
  - `qtd_itens_caros`: quantidade de elementos de `itens` com `preco >= 100.0` (`0` quando `itens` for vazio ou `NULL`).
- Retorne `id_pedido`, `total_bruto`, `qtd_itens_caros`, ordenado por `id_pedido`.

## 🔴 Desafio — Ingestão resiliente de webhooks com Spark 4.3 `VARIANT`
Você recebe webhooks JSON cujo esquema evoluiu ao longo do tempo (campos opcionais novos, tipos diferentes) e onde eventuais linhas chegam truncadas/corrompidas.
**Seu desafio:** implemente `auditar_webhooks_variant(df_eventos)` sobre `(id_evento, payload_json)` usando `try_parse_json` e `try_variant_get` para devolver:
- `id_evento` (`STRING`);
- `json_valido` (`BOOLEAN`: `True` se `try_parse_json` produziu `VARIANT` não nulo);
- `tipo_evento` (`STRING`: caminho `$.tipo`);
- `valor_pago` (`DOUBLE`: caminho `$.pagamento.valor`).
Ordene por `id_evento`.
