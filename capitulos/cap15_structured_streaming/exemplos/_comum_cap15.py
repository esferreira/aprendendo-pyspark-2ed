"""Helpers compartilhados para fontes JSON atomicas, checkpoints e metricas no Cap. 15."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import sys
import time

RAIZ_REPO = Path(__file__).resolve().parents[3]
if str(RAIZ_REPO) not in sys.path:
    sys.path.insert(0, str(RAIZ_REPO))

from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

SCHEMA_PEDIDOS = StructType(
    [
        StructField("id_pedido", StringType(), False),
        StructField("cliente", StringType(), False),
        StructField("categoria", StringType(), False),
        StructField("valor", DoubleType(), False),
        StructField("event_time", TimestampType(), False),
    ]
)


def preparar_diretorio_limpo(pasta: Path) -> Path:
    """Recria pasta limpa para garantir execucao deterministica dos micro-lotes."""
    if pasta.exists():
        shutil.rmtree(pasta)
    pasta.mkdir(parents=True, exist_ok=True)
    return pasta


def escrever_lote_json(
    pasta_entrada: Path,
    nome_arquivo: str,
    registros: list[dict[str, object]],
) -> Path:
    """Grava arquivo JSON Lines de forma atomica (.tmp -> replace) para leitura por streaming."""
    pasta_entrada.mkdir(parents=True, exist_ok=True)
    destino = pasta_entrada / nome_arquivo
    temporario = pasta_entrada / f".{nome_arquivo}.tmp"
    conteudo = "\n".join(json.dumps(reg, ensure_ascii=False) for reg in registros) + "\n"
    temporario.write_text(conteudo, encoding="utf-8")
    os.replace(temporario, destino)
    existentes = [p for p in pasta_entrada.glob("*.json") if p != destino]
    if existentes:
        novo_mtime = max(p.stat().st_mtime for p in existentes) + 2.0
    else:
        novo_mtime = float(int(time.time()) - 300)
    os.utime(destino, (novo_mtime, novo_mtime))
    return destino


def listar_arquivos_checkpoint(pasta_checkpoint: Path) -> dict[str, list[str]]:
    """Lista arquivos reais gravados dentro da arvore de checkpoint do Spark."""
    if not pasta_checkpoint.exists():
        return {"raiz": [], "offsets": [], "commits": [], "sources": []}

    def _nomes(sub: Path) -> list[str]:
        if not sub.exists():
            return []
        return sorted(
            str(p.relative_to(sub)).replace("\\", "/")
            for p in sub.rglob("*")
            if p.is_file() and not p.name.endswith(".crc")
        )

    raiz = sorted(
        p.name
        for p in pasta_checkpoint.iterdir()
        if p.is_file() and not p.name.endswith(".crc")
    )
    return {
        "raiz": raiz,
        "offsets": _nomes(pasta_checkpoint / "offsets"),
        "commits": _nomes(pasta_checkpoint / "commits"),
        "sources": _nomes(pasta_checkpoint / "sources"),
    }


def resumir_progressos(progressos: list[dict[str, object]]) -> list[dict[str, object]]:
    """Extrai batchId, linhas lidas, watermark e metricas de estado de recentProgress."""
    resumo: list[dict[str, object]] = []
    for p in progressos:
        ev = p.get("eventTime") or {}
        ops = p.get("stateOperators") or []
        op0 = ops[0] if ops else {}
        custom = (op0.get("customMetrics") or {}) if isinstance(op0, dict) else {}
        resumo.append(
            {
                "batchId": int(p.get("batchId", -1)),
                "numInputRows": int(p.get("numInputRows", 0) or 0),
                "watermark": ev.get("watermark") if isinstance(ev, dict) else None,
                "numRowsTotal": int(op0.get("numRowsTotal", 0) or 0) if isinstance(op0, dict) else 0,
                "numRowsUpdated": int(op0.get("numRowsUpdated", 0) or 0) if isinstance(op0, dict) else 0,
                "numRowsRemoved": int(op0.get("numRowsRemoved", 0) or 0) if isinstance(op0, dict) else 0,
                "numRowsDroppedByWatermark": int(
                    op0.get("numRowsDroppedByWatermark", custom.get("numRowsDroppedByWatermark", 0)) or 0
                )
                if isinstance(op0, dict)
                else 0,
            }
        )
    return resumo
