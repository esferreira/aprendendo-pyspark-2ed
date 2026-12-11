param(
    [int]$PortaJupyter = 8888,
    [int]$PortaSparkUI = 4040
)

if (-not (Test-Path "pyproject.toml")) {
    Write-Host "ERRO: execute este script a partir da pasta raiz do projeto (ex.: C:\aprendendo_pyspark\aprendendo-pyspark-2ed)." -ForegroundColor Red
    exit 1
}

Write-Host "Subindo JupyterLab dentro do conteiner 'aprendendo-pyspark-2ed'..." -ForegroundColor Cyan
Write-Host " - JupyterLab (copie a URL com ?token=... abaixo): http://127.0.0.1:$PortaJupyter"
Write-Host " - Spark UI: http://127.0.0.1:$PortaSparkUI"
Write-Host " - Para encerrar quando terminar: pressione Ctrl+C duas vezes.`n"

docker run --rm `
    -v "${PWD}:/app" `
    -w /app `
    -p "${PortaJupyter}:8888" `
    -p "${PortaSparkUI}:4040" `
    aprendendo-pyspark-2ed `
    uv run --no-sync jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root
