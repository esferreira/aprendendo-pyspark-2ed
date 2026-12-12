"""Exemplo 5 do Cap. 16: Quebre de proposito (dbutils/RDD/UC) + Desconfie da IA."""

from __future__ import annotations

from pathlib import Path
import subprocess
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap16_pyspark_no_databricks.exemplos._comum_cap16 import (
    ConfigAmbiente,
    enriquecer_e_resumir_pedidos,
    gerar_pedidos_cap16,
    validar_identificador_uc,
)

CODIGO_IA_ENGESSADO = """\
raw_df = spark.read.parquet("dbfs:/mnt/dados/pedidos.parquet")
pares = raw_df.rdd.map(lambda r: (r["categoria"], r["valor"]))
uf = dbutils.widgets.get("uf")
display(raw_df.filter(f"uf = '{uf}'"))
raw_df.write.mode("overwrite").saveAsTable("resumo_pedidos")
"""


def _testar_rdd_em_connect_subprocesso() -> str:
    trecho = (
        "import os, sys; "
        "os.environ['PYSPARK_PYTHON']=sys.executable; "
        "os.environ['PYSPARK_DRIVER_PYTHON']=sys.executable; "
        "from pyspark.sql import SparkSession; "
        "s = SparkSession.builder.appName('cap16_ex05_probe').remote('local[2]').getOrCreate(); "
        "df = s.range(3); "
        "\ntry:\n  _ = df.rdd\nexcept Exception as e:\n  print(f'{type(e).__name__}: {str(e).splitlines()[0]}')\n"
        "finally:\n  s.stop()"
    )
    proc = subprocess.run(
        [sys.executable, "-c", trecho],
        capture_output=True,
        text=True,
        check=False,
    )
    for ln in reversed((proc.stdout or "").splitlines()):
        if "Error:" in ln or "Exception:" in ln:
            return ln.strip()
    return (proc.stderr or proc.stdout).strip()[:200]


def executar_quebras_e_ia(spark: SparkSession) -> dict[str, object]:
    """Executa 3 falhas classicas de portabilidade e audita um codigo engessado gerado por IA."""
    # 1A) Quebre: chamar global implicita `dbutils` fora do notebook Databricks
    erro_dbutils = ""
    try:
        dbutils.widgets.get("uf")  # type: ignore[name-defined]  # noqa: F821
    except Exception as exc:
        erro_dbutils = f"{type(exc).__name__}: {exc}"

    # 1B) Quebre: maiuscula e normalizada para minusculas no UC; ponto/espaco/barra levantam erro
    uc_normalizado = validar_identificador_uc("Vendas_Brutas_2026")
    erro_uc = ""
    try:
        validar_identificador_uc("Vendas.Brutas 2026")
    except Exception as exc:
        erro_uc = f"{type(exc).__name__}: {exc}"

    # 1C) Quebre: acessar `.rdd` em sessao Spark Connect (equivalente ao Serverless)
    erro_rdd_connect = _testar_rdd_em_connect_subprocesso()

    # 2) Desconfie da IA: auditoria objetiva de anti-padroes + versao portatil executada
    achados_ia: list[str] = []
    if "dbfs:/mnt/" in CODIGO_IA_ENGESSADO:
        achados_ia.append("Usa dbfs:/mnt/... legado (substituir por /Volumes/<cat>/<esq>/<vol>/ ou ConfigAmbiente)")
    if ".rdd." in CODIGO_IA_ENGESSADO:
        achados_ia.append("Usa .rdd.map (falha em Serverless Compute e Spark Connect)")
    if "dbutils." in CODIGO_IA_ENGESSADO or "display(" in CODIGO_IA_ENGESSADO:
        achados_ia.append("Depende de globais dbutils/display (quebra em testes locais e scripts Python)")
    if '.saveAsTable("resumo_pedidos")' in CODIGO_IA_ENGESSADO:
        achados_ia.append("Nome de tabela sem 3 niveis (catalogo.esquema.tabela) para Unity Catalog")

    cfg_prod = ConfigAmbiente(ambiente="databricks", catalogo="empresa_prod", esquema="vendas_prata", volume="landing")
    df = gerar_pedidos_cap16(spark)
    resumo_portatil = [
        {
            "categoria": r["categoria"],
            "qtd_pedidos": int(r["qtd_pedidos"]),
            "receita_liquida": float(r["receita_liquida"]),
        }
        for r in enriquecer_e_resumir_pedidos(df).collect()
    ]

    return {
        "erro_dbutils": erro_dbutils,
        "uc_normalizado": uc_normalizado,
        "erro_uc": erro_uc,
        "erro_rdd_connect": erro_rdd_connect,
        "achados_ia": achados_ia,
        "destino_auditado_uc": cfg_prod.nome_tabela("resumo_pedidos"),
        "volume_auditado_uc": cfg_prod.caminho_arquivo("raw/pedidos.parquet"),
        "resumo_portatil": resumo_portatil,
    }


def main() -> None:
    spark = criar_sessao("cap16_ex05_quebre_ia", master="local[2]", particoes_shuffle=2)
    try:
        res = executar_quebras_e_ia(spark)
        print("1) Quebre de proposito:")
        print(f"   dbutils local       -> {res['erro_dbutils']}")
        print(f"   Normalizacao UC     -> 'Vendas_Brutas_2026' -> {res['uc_normalizado']!r}")
        print(f"   Nome UC invalido    -> {res['erro_uc']}")
        print(f"   .rdd no Connect     -> {res['erro_rdd_connect']}")
        print("2) Desconfie da IA (4 falhas no codigo engessado):")
        for idx, item in enumerate(res["achados_ia"], 1):
            print(f"   {idx}. {item}")
        print(f"   Versao auditada UC  -> tabela={res['destino_auditado_uc']} | volume={res['volume_auditado_uc']}")
        print(f"   Resultado portatil  -> {res['resumo_portatil']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
