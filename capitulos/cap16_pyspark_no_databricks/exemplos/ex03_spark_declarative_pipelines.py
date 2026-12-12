"""Exemplo 3 do Cap. 16: Apache Spark Declarative Pipelines (`pyspark.pipelines`) real."""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import sys

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql import SparkSession

from aprendendo_pyspark.sessao import criar_sessao


def montar_projetos_sdp(pasta_base: Path) -> tuple[Path, Path, Path]:
    """Cria projeto SDP valido e variante quebrada para validar dry-run e run."""
    if pasta_base.exists():
        shutil.rmtree(pasta_base)

    proj_valido = pasta_base / "projeto_valido"
    transf_v = proj_valido / "transformations"
    transf_v.mkdir(parents=True, exist_ok=True)
    storage_dir = (pasta_base / "storage").resolve()
    storage_dir.mkdir(parents=True, exist_ok=True)
    warehouse_dir = proj_valido / "spark-warehouse"

    (proj_valido / "spark-pipeline.yml").write_text(
        "\n".join(
            [
                "name: pipeline_pedidos_cap16",
                "libraries:",
                "  - glob:",
                "      include: transformations/**",
                f"storage: {storage_dir.as_uri()}",
                "database: default",
                "configuration:",
                '  spark.sql.shuffle.partitions: "2"',
                "",
            ]
        ),
        encoding="utf-8",
    )

    (transf_v / "pedidos_sdp.py").write_text(
        '''"""Definicao declarativa portatil com Apache Spark 4.3 Declarative Pipelines."""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType

spark: SparkSession

_SCHEMA = StructType(
    [
        StructField("id_pedido", StringType(), False),
        StructField("categoria", StringType(), False),
        StructField("valor", DoubleType(), False),
        StructField("pago", BooleanType(), False),
    ]
)


@dp.temporary_view
def pedidos_brutos_tv() -> DataFrame:
    dados = [
        ("P-1", "Eletronicos", 400.0, True),
        ("P-2", "Livros", 100.0, True),
        ("P-3", "Livros", 200.0, False),
        ("P-4", "Moveis", 1000.0, True),
    ]
    return spark.createDataFrame(dados, schema=_SCHEMA)


@dp.materialized_view
def resumo_categorias_mv() -> DataFrame:
    return (
        spark.read.table("pedidos_brutos_tv")
        .filter(F.col("pago") == F.lit(True))
        .groupBy("categoria")
        .agg(
            F.count("*").alias("qtd_pedidos"),
            F.round(F.sum("valor"), 2).alias("receita_bruta"),
        )
    )
''',
        encoding="utf-8",
    )

    proj_quebrado = pasta_base / "projeto_quebrado"
    transf_q = proj_quebrado / "transformations"
    transf_q.mkdir(parents=True, exist_ok=True)
    (proj_quebrado / "spark-pipeline.yml").write_text(
        "\n".join(
            [
                "name: pipeline_quebrado_cap16",
                "libraries:",
                "  - glob:",
                "      include: transformations/**",
                f"storage: {storage_dir.as_uri()}",
                "database: default",
                "",
            ]
        ),
        encoding="utf-8",
    )
    (transf_q / "quebrado.py").write_text(
        '''from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

spark: SparkSession


@dp.materialized_view
def falha_tabela_inexistente() -> DataFrame:
    return spark.read.table("tabela_inexistente_cap16")
''',
        encoding="utf-8",
    )

    return proj_valido, proj_quebrado, warehouse_dir


def _localizar_cli_pipelines() -> str:
    candidato = Path(sys.executable).with_name("spark-pipelines")
    if candidato.exists():
        return str(candidato)
    return "spark-pipelines"


def _executar_cli(args: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env.setdefault("PYSPARK_PYTHON", sys.executable)
    env.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    return subprocess.run(
        args,
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def demonstrar_spark_declarative_pipelines(
    pasta_base: Path,
    spark: SparkSession | None = None,
) -> dict[str, object]:
    """Executa spark-pipelines dry-run (valido e quebrado) e run completo no projeto."""
    proj_valido, proj_quebrado, warehouse_dir = montar_projetos_sdp(pasta_base)
    cli = _localizar_cli_pipelines()

    dry_ok = _executar_cli([cli, "dry-run", "--spec", "spark-pipeline.yml"], proj_valido)
    dry_err = _executar_cli([cli, "dry-run", "--spec", "spark-pipeline.yml"], proj_quebrado)
    run_ok = _executar_cli([cli, "run", "--spec", "spark-pipeline.yml"], proj_valido)

    # Le o resultado materializado no diretorio de warehouse ou storage do projeto
    criou_sessao = spark is None
    sessao = spark if spark is not None else criar_sessao(
        "cap16_ex03_sdp_leitura",
        master="local[2]",
        particoes_shuffle=2,
    )
    try:
        candidatos = [
            warehouse_dir / "resumo_categorias_mv",
            pasta_base / "storage" / "resumo_categorias_mv",
            pasta_base / "storage" / "tables" / "resumo_categorias_mv",
        ]
        pasta_mv = next(
            (p for p in candidatos if p.exists() and list(p.glob("*.parquet"))),
            None,
        )
        if pasta_mv is not None:
            df_mv = sessao.read.parquet(str(pasta_mv))
        else:
            encontrados = [p for p in pasta_base.rglob("*.parquet") if p.is_file()]
            if not encontrados:
                raise FileNotFoundError(
                    f"Nenhum Parquet materializado encontrado em {pasta_base}. "
                    f"run_rc={run_ok.returncode} stdout={run_ok.stdout[-500:]} stderr={run_ok.stderr[-500:]}"
                )
            df_mv = sessao.read.parquet(str(encontrados[0].parent))
        linhas = [
            {
                "categoria": r["categoria"],
                "qtd_pedidos": int(r["qtd_pedidos"]),
                "receita_bruta": float(r["receita_bruta"]),
            }
            for r in df_mv.orderBy("categoria").collect()
        ]
    finally:
        if criou_sessao:
            sessao.stop()

    trecho_erro = ""
    for ln in (dry_err.stderr + "\n" + dry_err.stdout).splitlines():
        if any(k in ln for k in ("TABLE_OR_VIEW_NOT_FOUND", "AnalysisException", "Error", "Exception")):
            trecho_erro = ln.strip()
            break

    return {
        "dry_run_valido_rc": int(dry_ok.returncode),
        "dry_run_quebrado_rc": int(dry_err.returncode),
        "dry_run_erro_trecho": trecho_erro or (dry_err.stderr or dry_err.stdout).strip()[:200],
        "run_rc": int(run_ok.returncode),
        "run_stderr_tail": (run_ok.stderr or "")[-600:],
        "linhas_mv": linhas,
    }


def main() -> None:
    pasta = RAIZ_REPO / "saidas" / "cap16" / "ex03"
    res = demonstrar_spark_declarative_pipelines(pasta)
    print(f"spark-pipelines dry-run (valido)   -> EXIT={res['dry_run_valido_rc']}")
    print(f"spark-pipelines dry-run (quebrado) -> EXIT={res['dry_run_quebrado_rc']}")
    print(f"  Erro capturado antes de gravar   -> {res['dry_run_erro_trecho']}")
    print(f"spark-pipelines run (valido)       -> EXIT={res['run_rc']}")
    print("Materialized view resumo_categorias_mv:")
    for linha in res["linhas_mv"]:
        print(f"  {linha}")


if __name__ == "__main__":
    main()
