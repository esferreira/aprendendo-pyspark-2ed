# Exercícios do Capítulo 17 — Código de produção, testes e visualizações rápidas

Implemente as três funções em `exercicios_cap17.py` e valide tanto no **Windows nativo (`uv`)** quanto no **Docker**:
`uv run pytest capitulos/cap17_producao_testes_e_plot/tests -v`

1. 🟢 **Verde — `filtrar_e_padronizar_pedidos(df, valor_minimo=0.0)`:**  
   Escreva uma transformação pura (`DataFrame -> DataFrame`) que mantenha apenas linhas com `status == "PAGO"` e `valor >= valor_minimo`, padronizando `uf` em maiúsculas sem espaços laterais (`F.upper(F.trim(...))`) e `categoria` sem espaços laterais (`F.trim(...)`).

2. 🟡 **Amarelo — `validar_contrato_e_resumir(df, df_esperado, taxa_imposto=0.10)`:**  
   Componha limpeza e agregação via `DataFrame.transform`, valide o resultado com `assertSchemaEqual(..., ignoreNullable=True)` e `assertDataFrameEqual(..., checkRowOrder=False, rtol=1e-5)` contra `df_esperado` e devolva o `DataFrame` resultante.

3. 🔴 **Desafio — `executar_job_observavel_com_plot(df_bruto, pasta_saida, env=None, logger=None)`:**  
   Carregue `ConfigPipeline` via `carregar_config_ambiente(env)`, encadeie as transformações puras usando os parâmetros de `cfg`, gere gráfico de barras com `df_resumo.plot.bar(x="categoria", y="receita_liquida")`, salve `grafico_job.html` em `pasta_saida`, emita um log JSON estruturado (`registrar_evento_json`) contendo `ambiente` e `categorias`, e devolva `{"ambiente", "df_resumo", "html_path", "log_json"}`.
