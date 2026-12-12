# Dicas — Capítulo 16

- **Verde:** instancie `cfg = ConfigAmbiente(ambiente=ambiente, catalogo=catalogo, esquema=esquema, volume=volume, pasta_local=pasta_local)` e devolva `{"tabela": cfg.nome_tabela(tabela), "caminho": cfg.caminho_arquivo(subcaminho)}`.
- **Amarelo:** aplique `df.filter(F.col("uf") == F.lit(uf_filtro))` antes ou junto de `enriquecer_e_resumir_pedidos(df, taxa_imposto=taxa_imposto)`.
- **Vermelho:** reutilize `obter_parametro` (de `exemplos.ex04_widgets_parametros_e_jobs`), `ConfigAmbiente` e `enriquecer_e_resumir_pedidos`, convertendo as linhas coletadas em lista de dicionários `{"categoria": ..., "qtd_pedidos": int(...), "receita_liquida": float(...)}`.
