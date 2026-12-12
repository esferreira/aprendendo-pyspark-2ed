"""Exemplo 4 do Cap. 17: Configuracao por ambiente, logging JSON estruturado e checagem de CI."""

from __future__ import annotations

import io
import logging
from pathlib import Path
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao
from capitulos.cap17_producao_testes_e_plot.exemplos._pipeline_producao import (
    carregar_config_ambiente,
    gerar_eventos_producao,
    registrar_evento_json,
)
from capitulos.cap17_producao_testes_e_plot.exemplos.ex01_separacao_transformacoes_puras import (
    executar_pipeline_puro,
)


def demonstrar_config_logging_e_ci(spark: SparkSession) -> dict[str, object]:
    """Executa pipeline em dois perfis, grava logs JSON e inspeciona o workflow de CI."""
    buffer_logs = io.StringIO()
    logger = logging.getLogger("cap17.pipeline.producao")
    logger.handlers.clear()
    handler = logging.StreamHandler(buffer_logs)
    handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    df_bruto = gerar_eventos_producao(spark)
    logs_gerados: list[str] = []
    for env_dict in (
        {"PIPELINE_AMBIENTE": "dev"},
        {"PIPELINE_AMBIENTE": "prod", "PIPELINE_VALOR_MINIMO": "100.0"},
    ):
        cfg = carregar_config_ambiente(env_dict)
        df_out = executar_pipeline_puro(df_bruto, cfg)
        qtd_cat = df_out.count()
        payload = registrar_evento_json(
            logger,
            "pipeline_concluido",
            ambiente=cfg.ambiente,
            valor_minimo=cfg.valor_minimo,
            taxa_imposto=cfg.taxa_imposto,
            categorias_saida=qtd_cat,
        )
        logs_gerados.append(payload)

    ci_path = RAIZ_REPO / ".github" / "workflows" / "ci.yml"
    ci_texto = ci_path.read_text(encoding="utf-8") if ci_path.exists() else ""
    passos_ci = {
        "java_21": 'java-version: "21"' in ci_texto,
        "uv_sync_frozen": "uv sync --all-extras --frozen" in ci_texto,
        "pytest_gabarito": "uv run pytest --gabarito -v" in ci_texto,
    }

    return {
        "logs_json": logs_gerados,
        "log_bruto": buffer_logs.getvalue().strip().splitlines(),
        "passos_ci": passos_ci,
    }


def main() -> None:
    spark = criar_sessao("cap17_ex04_logging_ci", master="local[2]", particoes_shuffle=2)
    try:
        res = demonstrar_config_logging_e_ci(spark)
        print("Logs estruturados emitidos (JSON):")
        for linha in res["log_bruto"]:
            print(f"  {linha}")
        print(f"Passos declarados no CI (.github/workflows/ci.yml): {res['passos_ci']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
