# Catálogo de Dados — *Aprendendo PySpark (2ª Edição)*

Este catálogo documenta cada conjunto de dados utilizado pelo livro e pelo repositório: origem, licença verificada, tamanho, checksum, capítulos que o utilizam e perguntas reais para explorar.

> **Regra de versionamento:** apenas o conjunto sintético pequeno (`pedidos_varejo.csv`, ~0,9 MB) fica no histórico do Git. Bases abertas públicas maiores são baixadas e verificadas por `uv run python dados/baixar_dados.py` dentro de `dados/abertos/` (ignorada pelo `.gitignore`).

---

## 1. Pedidos de Varejo (Sintético Determinístico)

- **Arquivo local:** `dados/pedidos_varejo.csv` (gerado por `dados/gerar_dados.py`, semente `42`)
- **Fonte:** Gerador próprio do repositório (100% sintético, zero dados pessoais reais)
- **Licença:** MIT (mesma licença do repositório)
- **Tamanho aproximado:** ~0,9 MB (15.000 linhas)
- **Capítulos que utilizam:** Capítulo 3 (exemplos `ex02`–`ex07` e suíte `pytest`), além dos testes unitários da Parte II
- **Perguntas interessantes para explorar:**
  - Qual região concentra mais pedidos entregues vs. maior faturamento?
  - Por que a distribuição desigual entre regiões (`Sudeste` 48% vs `Norte` 5%) muda o comportamento quando agrupamos por chave?
  - Como os ~2% de valores nulos propositais em `categoria` afetam filtros e junções?

---

## 2. Fundos de Investimento — Informe Diário (CVM / Governo Federal)

- **Arquivos locais (após `dados/baixar_dados.py`):** `dados/abertos/cvm_fundos/inf_diario_fi_202609.csv`, `inf_diario_fi_202610.csv`, `inf_diario_fi_202611.csv`
- **Fonte oficial:** Portal de Dados Abertos da Comissão de Valores Mobiliários (CVM) — `https://dados.cvm.gov.br/dataset/fi-doc-inf_diario`
- **URLs diretas:**
  - `https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/inf_diario_fi_202609.zip`
  - `https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/inf_diario_fi_202610.zip`
  - `https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/inf_diario_fi_202611.zip`
- **Licença:** Política de Dados Abertos do Poder Executivo Federal (Decreto nº 8.777/2016) / Creative Commons Atribuição (CC-BY), reutilização livre com citação da fonte institucional (CVM).
- **Tamanhos e Checksums (SHA-256 dos `.zip` conferidos em 10/12/2026):**
  - `inf_diario_fi_202609.zip`: `11.638.951` bytes · SHA-256 `767baab2c7d11af44c959da984bcef0a33298a0f0b6af1e3f861a0f123ebc7bf`
  - `inf_diario_fi_202610.zip`: `11.794.653` bytes · SHA-256 `947b7fd72e24a96c3dded4bd29ad83236ce5ac3592a3a9c58611f72720143c83`
  - `inf_diario_fi_202611.zip`: `10.636.502` bytes · SHA-256 `bce6b2464a62a13cdac0a6e57b68d80b3ada0efd0579d55c2b4685e2c3a48676`
  - *(Somados ao cadastro abaixo, totalizam **168,2 MB** em CSVs descompactados.)*
- **Capítulos que utilizam:** Capítulo 3 (`ex08_dados_abertos_particoes.py` — múltiplas partições e `maxPartitionBytes`), Parte II (agregações/janelas/joins) e Parte IV (performance).
- **Perguntas interessantes para explorar:**
  - Quantas partições o Spark cria ao ler ~150 MB de CSVs com `maxPartitionBytes` padrão (`128 MB`) vs. `32 MB`?
  - Quais fundos tiveram maior captação líquida (`CAPTC_DIA - RESG_DIA`) no período de set–nov/2026?
  - Quantos fundos diferentes reportam cota e patrimônio líquido diariamente no Brasil?

---

## 3. Fundos de Investimento — Cadastro de Fundos (CVM / Governo Federal)

- **Arquivo local:** `dados/abertos/cvm_fundos/cad_fi.csv`
- **Fonte oficial:** Portal de Dados Abertos da CVM — `https://dados.cvm.gov.br/dataset/fi-cad`
- **URL direta:** `https://dados.cvm.gov.br/dados/FI/CAD/DADOS/cad_fi.csv`
- **Licença:** Política de Dados Abertos do Poder Executivo Federal (Decreto nº 8.777/2016) / CC-BY (CVM).
- **Tamanho e Checksum (conferidos em 10/12/2026):** `17.928.961` bytes (~17,1 MB) · SHA-256 `f5f5b48ae063e97fbef59d5eca545299cd842ce01515aafa7c1c3be6141e140f`
- **Capítulos que utilizam:** Capítulo 7 (joins reais entre `inf_diario_fi` e `cad_fi` por CNPJ/classe, chaves duplicadas históricas de classes e nulos), Capítulo 11 (Parquet) e Capítulo 19 (projeto medalhão).
- **Perguntas interessantes para explorar:**
  - Qual classe de fundo (Renda Fixa, Multimercado, Ações, FIDC...) concentra mais patrimônio líquido quando cruzamos `inf_diario_fi` com `cad_fi`?
  - Existem fundos no informe diário cujo CNPJ aparece mais de uma vez no cadastro por mudança de situação/classe?
