"""Exemplo 4 do Cap. 16: Parametrizacao portatil entre CLI/ambiente local e Databricks Widgets."""

from __future__ import annotations

import os
from pathlib import Path
import sys
from types import SimpleNamespace

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap16_pyspark_no_databricks.exemplos._comum_cap16 import (
    ConfigAmbiente,
    enriquecer_e_resumir_pedidos,
    gerar_pedidos_cap16,
)


def obter_parametro(
    nome: str,
    padrao: str,
    overrides: dict[str, str] | None = None,
    dbutils_obj: object | None = None,
) -> str:
    """Resolve parametro com precedencia: overrides -> env -> dbutils.widgets -> padrao."""
    if overrides and nome in overrides:
        return str(overrides[nome])
    env_chave = f"PYSPARK_PARAM_{nome.upper()}"
    if env_chave in os.environ and os.environ[env_chave] != "":
        return os.environ[env_chave]
    if dbutils_obj is not None:
        widgets = getattr(dbutils_obj, "widgets", None)
        if widgets is not None:
            try:
                valor = widgets.get(nome)
                if valor is not None and str(valor) != "":
                    return str(valor)
            except Exception:
                pass
    return padrao


def executar_tarefa_parametrizada(
    spark: SparkSession,
    overrides: dict[str, str] | None = None,
    dbutils_obj: object | None = None,
) -> dict[str, object]:
    """Executa pipeline parametrizado pronto para Job local (CLI/env) ou Databricks Job."""
    ambiente = obter_parametro("ambiente", "local", overrides=overrides, dbutils_obj=dbutils_obj)
    catalogo = obter_parametro("catalogo", "spark_catalog", overrides=overrides, dbutils_obj=dbutils_obj)
    esquema = obter_parametro("esquema", "vendas", overrides=overrides, dbutils_obj=dbutils_obj)
    uf_filtro = obter_parametro("uf", "TODAS", overrides=overrides, dbutils_obj=dbutils_obj)

    cfg = ConfigAmbiente(ambiente=ambiente, catalogo=catalogo, esquema=esquema)
    df = gerar_pedidos_cap16(spark)
    if uf_filtro != "TODAS":
        df = df.filter(F.col("uf") == F.lit(uf_filtro))

    linhas = [
        {
            "categoria": r["categoria"],
            "qtd_pedidos": int(r["qtd_pedidos"]),
            "receita_liquida": float(r["receita_liquida"]),
        }
        for r in enriquecer_e_resumir_pedidos(df).collect()
    ]
    return {
        "ambiente": ambiente,
        "uf_filtro": uf_filtro,
        "tabela_destino": cfg.nome_tabela("resumo_diario"),
        "caminho_entrada": cfg.caminho_arquivo("raw/pedidos.json"),
        "linhas": linhas,
    }


def main() -> None:
    spark = criar_sessao("cap16_ex04_widgets_jobs", master="local[2]", particoes_shuffle=2)
    try:
        res_local = executar_tarefa_parametrizada(
            spark,
            overrides={"ambiente": "local", "uf": "SP"},
        )
        # Simula dbutils.widgets de um Databricks Job passando o mesmo contrato
        widgets_simulados = {"ambiente": "databricks", "catalogo": "prod_br", "esquema": "comercial", "uf": "SP"}
        dbutils_simulado = SimpleNamespace(widgets=SimpleNamespace(get=lambda k: widgets_simulados[k]))
        res_db = executar_tarefa_parametrizada(spark, dbutils_obj=dbutils_simulado)

        print("Execucao parametrizada (CLI/overrides locais):")
        print(f"  destino={res_local['tabela_destino']} | uf={res_local['uf_filtro']} | linhas={res_local['linhas']}")
        print("Execucao parametrizada (contrato dbutils.widgets do Databricks Job):")
        print(f"  destino={res_db['tabela_destino']} | caminho={res_db['caminho_entrada']} | linhas={res_db['linhas']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
