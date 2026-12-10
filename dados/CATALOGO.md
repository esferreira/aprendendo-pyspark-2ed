# Catálogo de Dados — *Aprendendo PySpark (2ª Edição)*

Este catálogo documenta cada conjunto de dados utilizado pelo livro e pelo repositório: origem, licença oficial verificada na página da fonte, atribuição exigida, tamanho, checksum, capítulos que o utilizam e perguntas reais para explorar.

> **Regra de versionamento e redistribuição:** apenas o conjunto sintético pequeno (`pedidos_varejo.csv`, ~0,9 MB) fica versionado no Git. Bases públicas maiores **não são redistribuídas** pelo repositório: elas são baixadas diretamente da fonte oficial pelo script `uv run python dados/baixar_dados.py` para dentro de `dados/abertos/` (pasta ignorada pelo `.gitignore`).

---

## 1. Pedidos de Varejo (Sintético Determinístico)

- **Arquivo local:** `dados/pedidos_varejo.csv` (gerado por `dados/gerar_dados.py`, semente `42`)
- **Fonte:** Gerador próprio do repositório (100% sintético, zero dados pessoais reais)
- **Licença:** MIT (mesma licença do código do repositório)
- **Tamanho aproximado:** ~0,9 MB (15.000 linhas)
- **Capítulos que utilizam:** Capítulo 1 (comparativo em base pequena), Capítulo 3 (`ex02`–`ex07` e suíte `pytest`), Capítulo 5 (`ex01`, `ex04`), Capítulo 6 (`ex01`), Capítulo 8 (`ex01`–`ex03`) e testes unitários da Parte II
- **Perguntas interessantes para explorar:**
  - Qual região concentra mais pedidos entregues vs. maior faturamento?
  - Por que a distribuição desigual entre regiões (`Sudeste` 48% vs `Norte` 5%) muda o comportamento quando agrupamos por chave?
  - Como os ~2% de valores nulos propositais em `categoria` afetam filtros e junções?

---

## 2. Fundos de Investimento — Informe Diário (CVM / Portal de Dados Abertos)

- **Arquivos locais (baixados da fonte oficial por `dados/baixar_dados.py`):** `dados/abertos/cvm_fundos/inf_diario_fi_202609.csv`, `inf_diario_fi_202610.csv`, `inf_diario_fi_202611.csv`
- **Fonte oficial:** Portal de Dados Abertos da Comissão de Valores Mobiliários (CVM) — `https://dados.cvm.gov.br/dataset/fi-doc-inf_diario`
- **URLs diretas:**
  - `https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/inf_diario_fi_202609.zip`
  - `https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/inf_diario_fi_202610.zip`
  - `https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/inf_diario_fi_202611.zip`
- **Licença oficial conferida na página da CVM:** **Licença Aberta para Bases de Dados (ODbL) do Open Data Commons** (`https://opendatacommons.org/licenses/odbl/`).
  - **Atribuição ODbL:** *"Contém informações extraídas da base de dados Informe Diário de Fundos de Investimento da Comissão de Valores Mobiliários (CVM), disponibilizada sob a Open Database License (ODbL)."*
  - **Aviso importante sobre distribuição:** este repositório não redistribui os arquivos da CVM; cada leitor baixa diretamente da origem oficial. Se você publicar ou distribuir uma base derivada construída a partir destes dados, as cláusulas da **ODbL** (atribuição e compartilhamento pela mesma licença / *share-alike*) se aplicam.
- **Tamanhos e Checksums (SHA-256 dos `.zip` conferidos em 10/12/2026):**
  - `inf_diario_fi_202609.zip`: `11.638.951` bytes · SHA-256 `767baab2c7d11af44c959da984bcef0a33298a0f0b6af1e3f861a0f123ebc7bf`
  - `inf_diario_fi_202610.zip`: `11.794.653` bytes · SHA-256 `947b7fd72e24a96c3dded4bd29ad83236ce5ac3592a3a9c58611f72720143c83`
  - `inf_diario_fi_202611.zip`: `10.636.502` bytes · SHA-256 `bce6b2464a62a13cdac0a6e57b68d80b3ada0efd0579d55c2b4685e2c3a48676`
  - *(Somados ao cadastro abaixo, totalizam **168,2 MB** em CSVs descompactados.)*
- **Capítulos que utilizam:** Capítulo 1 (`ex01_comparativo_motores.py` — benchmark justo DuckDB × Polars × pandas × PySpark em 1,56 milhão de linhas), Capítulo 3 (`ex08_dados_abertos_particoes.py`), Capítulo 6 (`ex02`, `ex05` com `inf_diario_fi_202611.csv`), Capítulo 7 (`ex01` cruzando com `cad_fi.csv`) e Parte IV.
- **Perguntas interessantes para explorar:**
  - Quantas partições o Spark cria ao ler ~151 MB de CSVs com `maxPartitionBytes` padrão (`128 MB`) vs. `32 MB`?
  - Por que somar `CAPTC_DIA` e `RESG_DIA` diretamente na tabela inteira sem investigar o grão e os relacionamentos entre fundos e classes pode gerar leitura enganosa?

---

## 3. Fundos de Investimento — Cadastro de Fundos (CVM / Portal de Dados Abertos)

- **Arquivos locais (baixados da fonte oficial por `dados/baixar_dados.py`):**
  - `dados/abertos/cvm_fundos/cad_fi.csv` — extrato cadastral legado (anterior à Resolução CVM 175 / fundos não adaptados)
  - `dados/abertos/cvm_fundos/registro_fundo_classe.zip` → extrai `registro_fundo.csv`, **`registro_classe.csv`** e `registro_subclasse.csv` — cadastro estruturado atual conforme a **Resolução CVM 175** (fundos, classes e subclasses)
- **Fonte oficial:** Portal de Dados Abertos da CVM — `https://dados.cvm.gov.br/dataset/fi-cad`
- **URLs diretas:**
  - `https://dados.cvm.gov.br/dados/FI/CAD/DADOS/cad_fi.csv`
  - `https://dados.cvm.gov.br/dados/FI/CAD/DADOS/registro_fundo_classe.zip`
  - Dicionário de dados: `https://dados.cvm.gov.br/dados/FI/CAD/META/meta_registro_fundo_classe.zip`
- **Licença oficial conferida na página da CVM:** **Licença Aberta para Bases de Dados (ODbL) do Open Data Commons** (`https://opendatacommons.org/licenses/odbl/`).
  - **Atribuição ODbL:** *"Contém informações extraídas do Cadastro de Fundos de Investimento da Comissão de Valores Mobiliários (CVM), disponibilizado sob a Open Database License (ODbL)."*
  - **Aviso:** não redistribuído pelo repositório; caso publique bases derivadas, aplicam-se as condições de atribuição e compartilhamento pela mesma licença (ODbL).
- **Observação de integridade:** diferentemente dos arquivos mensais fechados (`inf_diario_fi_202609..11.zip`), os cadastros (`cad_fi.csv` e `registro_fundo_classe.zip`) são atualizados diariamente pela CVM; por isso `baixar_dados.py` valida arquivo não vazio e integridade do ZIP ao baixar a versão vigente.
- **Características reais para estudo (Capítulos 4 e 7):** separador `;`, codificação `ISO-8859-1` (acentuação quebrada se lido como UTF-8 padrão), campos vazios consecutivos (`;;`), datas e códigos numéricos com formatação específica (`CNPJ_FUNDO` formatado em `cad_fi.csv` vs `CNPJ_Classe` numérico de 14 dígitos em `registro_classe.csv`).
- **Capítulos que utilizam:** Capítulo 4 (`ex01_csv_publico_sujo.py`), Capítulo 7 (`ex01_explosao_cvm_real.py` cruzando `inf_diario_fi_202611.csv` primeiro com `cad_fi.csv` legado e depois com `registro_classe.csv` RCVM 175), Capítulo 11 (Parquet) e Capítulo 19 (projeto medalhão).
- **Perguntas interessantes para explorar:**
  - Qual classe de fundo (Renda Fixa, Multimercado, Ações, FIDC...) concentra mais registros ativos e patrimônio declarado no cadastro?
  - Por que cruzar o Informe Diário de 11/2026 apenas contra `cad_fi.csv` deixa >93% das linhas sem par, e como normalizar `CNPJ_Classe` em `registro_classe.csv` resolve o casamento preservando 1:1?

---

## 4. Municípios do Brasil — API de Localidades (IBGE)

- **Arquivo local (baixado da fonte oficial por `dados/baixar_dados.py`):** `dados/abertos/ibge_localidades/municipios.json` (~2,4 MB, `5.571` municípios brasileiros)
- **Fonte oficial:** Serviço de Dados / API de Localidades do IBGE — `https://servicodados.ibge.gov.br/api/docs/localidades`
- **URL direta:** `https://servicodados.ibge.gov.br/api/v1/localidades/municipios`
- **Política / Termos de Uso:** Dados públicos oficiais brasileiros regidos pela **Política de Dados Abertos do Poder Executivo Federal (Decreto nº 8.777/2016)** e pela **Lei de Acesso à Informação (Lei nº 12.527/2011)**; fonte original: IBGE (*Instituto Brasileiro de Geografia e Estatística*). Este repositório não redistribui o arquivo; o leitor baixa diretamente da API oficial do IBGE.
- **Checksums e integridade:** ~`2.470.039` bytes (`cf005d0277172793bc3c3409a926aeae307dff6a3468d75c7edf8ffb7b49cf7a` na coleta de referência); validado como arquivo não vazio em `baixar_dados.py`.
- **Capítulos que utilizam:** Capítulo 9 (`ex01_json_aninhado_ibge.py` — árvore `STRUCT` de 4 níveis e chaves com hífen como `` `regiao-imediata` ``) e Capítulo 10 (`ex03_python_data_source.py` — fonte personalizada via Python Data Source API).
- **Perguntas interessantes para explorar:**
  - Por que chaves JSON governamentais com hífen (`regiao-imediata`, `regiao-intermediaria`) exigem crases (`` `...` ``) ao navegar por `F.col(...)`?
  - Quantos municípios têm `microrregiao` nula após criação de novo município (como Boa Esperança do Norte–MT) e quais UFs concentram mais municípios?
