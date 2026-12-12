# Repositório Oficial — *Aprendendo PySpark (2ª Edição)*

Código executável, dados sintéticos, roteiros de dados abertos, exercícios e testes automatizados do livro **Aprendendo PySpark — 2ª Edição** (versão-alvo: **Apache Spark 4.3.0** com Python **3.12**, licença MIT para o código em `https://github.com/esferreira/aprendendo-pyspark-2ed`).

> **Regra desta edição:** todo código apresentado no livro existe neste repositório e é validado em execução real.

---

## 1. Pré-requisitos

- **Python `3.12`** (fixado em `.python-version`; `requires-python = ">=3.11,<3.14"`, gerenciado automaticamente pelo `uv`)
- **Java 21 (LTS)** com `JAVA_HOME` configurado no sistema
- **`uv`** (recomendado) ou **Docker**

### Nota sobre versões e Delta Lake
Este repositório fixa **`pyspark[connect]==4.3.0`**, última versão estável da série Spark 4.x na data de abertura da edição (`30/10/2026`).  
Como o pacote `delta-spark==4.4.1` declara dependência `pyspark<=4.2.0,>=4.0.1`, o **Capítulo 12 (Delta Lake)** utiliza uma imagem Docker isolada (`Dockerfile.delta` → `aprendendo-pyspark-2ed-delta` com `pyspark==4.2.0` + `delta-spark==4.4.1`), preservando `pyproject.toml` e os Capítulos 1–11 intactos em `pyspark==4.3.0`.

---

## 2. Como configurar e testar o seu ambiente

Dentro da pasta clonada do repositório (`C:\aprendendo_pyspark\aprendendo-pyspark-2ed` no Windows):

```bash
uv sync --all-extras
uv run python -m aprendendo_pyspark.verificar_ambiente
uv run python dados/gerar_dados.py
```

*(Observação: o `uv sync` sincroniza o ambiente **exatamente** ao que você pediu na linha de comando. Use `--all-extras` de uma só vez para instalar tanto `polars`/`duckdb` quanto o `jupyterlab` sem remover extras anteriores.)*

Para validar suas respostas nos exercícios:

```bash
# Testa os exemplos e AS SUAS respostas em exercicios/
uv run pytest -v

# Valida o repositorio contra o gabarito oficial em solucoes/ (usado no CI)
uv run pytest --gabarito -v
```

### Dados abertos reais

Para baixar os conjuntos públicos oficiais da CVM (licença **ODbL** — Open Database License) e os municípios do IBGE usados nos Capítulos 1, 3, 4, 6, 7, 9, 10 e 11 (veja atribuição e detalhes em `dados/CATALOGO.md`):

```bash
uv run python dados/baixar_dados.py
```

### Alternativa via Docker (recomendada para gravação Parquet/CSV/ORC/JDBC no Windows e idêntica ao CI)

```bash
docker build -t aprendendo-pyspark-2ed .
docker run --rm -v "${PWD}:/app" -w /app -p 127.0.0.1:4040:4040 aprendendo-pyspark-2ed uv run --no-sync pytest -v

# JupyterLab dentro do contêiner (obrigatório a partir do Cap. 11 para gravar em disco via notebook):
.\scripts\jupyter_docker.ps1
```

### Imagem dedicada do Capítulo 12 (Delta Lake `4.4.1` + PySpark `4.2.0`)

```bash
docker build -f Dockerfile.delta -t aprendendo-pyspark-2ed-delta .
docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed-delta pytest capitulos/cap12_delta_lake/tests -v

# Gabarito do Cap. 12:
docker run --rm -v "${PWD}:/app" -w /app aprendendo-pyspark-2ed-delta pytest capitulos/cap12_delta_lake/tests --gabarito -v

# JupyterLab com suporte a Delta Lake:
.\scripts\jupyter_docker.ps1 -Imagem aprendendo-pyspark-2ed-delta
```

---

## 3. Mapa Capítulo → Pasta

| Capítulo | Pasta no repositório | Estado |
| :--- | :--- | :--- |
| Cap. 1 — Por que o Spark existe | `capitulos/cap01_por_que_o_spark_existe/` | Completo (revisado) |
| Cap. 2 — Montando o laboratório | `capitulos/cap02_montando_o_laboratorio/` | Completo (revisado) |
| Cap. 3 — Como o Spark pensa | `capitulos/cap03_como_o_spark_pensa/` | Completo (revisado) |
| Cap. 4 — O DataFrame por dentro | `capitulos/cap04_dataframe_por_dentro/` | Completo (revisado) |
| Cap. 5 — Transformações essenciais e modo ANSI | `capitulos/cap05_transformacoes_e_ansi/` | Completo (revisado) |
| Cap. 6 — Agregações e funções de janela | `capitulos/cap06_agregacoes_e_janelas/` | Completo |
| Cap. 7 — Junções (*joins*) sem medo | `capitulos/cap07_juncoes_sem_medo/` | Completo |
| Cap. 8 — SQL e DataFrame: duas línguas, um motor | `capitulos/cap08_sql_e_dataframe/` | Completo |
| Cap. 9 — Dados bagunçados e semiestruturados | `capitulos/cap09_dados_semiestruturados/` | Completo |
| Cap. 10 — Quando as funções nativas não atendem: estendendo o PySpark | `capitulos/cap10_estendendo_pyspark/` | Completo |
| Cap. 11 — Gravando e lendo em escala: formatos, partições, JDBC e *small files* | `capitulos/cap11_formatos_e_fontes/` | Completo |
| Cap. 12 — Delta Lake: a tabela que lembra | `capitulos/cap12_delta_lake/` | Completo (`Dockerfile.delta`) |
| Cap. 13 — Lendo o plano de execução | `capitulos/cap13_lendo_o_plano/` | Completo (`ex02` via Docker) |
| Cap. 14 — Os vilões da performance | `capitulos/cap14_viloes_performance/` | Completo (Windows e Docker) |
| Cap. 15 — Structured Streaming e dados em movimento | `capitulos/cap15_structured_streaming/` | Completo (via Docker; Windows sem `HADOOP_HOME` pula streaming em disco) |
| Cap. 16 — PySpark no Databricks | `capitulos/cap16_pyspark_no_databricks/` | Completo (`ex03` via Docker; demais 5 testes no Windows e Docker) |
| Cap. 17 — Código de produção, testes e visualizações rápidas | `capitulos/cap17_producao_testes_e_plot/` | Completo (Windows e Docker) |
| Cap. 18 — Panorama: pandas API on Spark e MLlib | `capitulos/cap18_pandas_api_e_mllib/` | Completo (Windows e Docker) |
| Cap. 19 — Projeto integrador: arquitetura medalhão ponta a ponta | `capitulos/cap19_projeto_medalhao/` | Completo (`ex04` em disco via Docker; demais 4 testes no Windows e Docker) |
| Cap. 20 — O teste técnico e o próximo passo | `capitulos/cap20_teste_tecnico_e_proximo_passo/` | Completo (Windows e Docker) |

---

## 4. Onde estão os apêndices e o prefácio

O texto completo do **Prefácio** e dos **Apêndices A–F** acompanha o manuscrito do livro (este repositório reúne os códigos executáveis, dados, exercícios e testes).

Para reproduzir localmente os exemplos extras de mensagens de erro do **Apêndice C**, execute:

```powershell
uv run python apendices/apendice_c_erros.py
uv run pytest apendices/tests/test_apendice_c.py -v
```
