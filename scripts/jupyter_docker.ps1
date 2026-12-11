param(
    [int]$PortaJupyter = 8888,
    [int]$PortaSparkUI = 4040,
    [string]$Imagem = "aprendendo-pyspark-2ed"
)

if (-not (Test-Path "pyproject.toml")) {
    Write-Host "ERRO: execute este script a partir da pasta raiz do projeto (ex.: C:\aprendendo_pyspark\aprendendo-pyspark-2ed)." -ForegroundColor Red
    exit 1
}

Write-Host "Subindo JupyterLab dentro do conteiner '$Imagem' (restrito a 127.0.0.1)..." -ForegroundColor Cyan
Write-Host " - JupyterLab (copie a URL com ?token=... abaixo): http://127.0.0.1:$PortaJupyter"
Write-Host " - Spark UI: http://127.0.0.1:$PortaSparkUI"
if ($PortaJupyter -ne 8888) {
    Write-Host " - ATENCAO: o log do Jupyter abaixo continuara mostrando :8888 na URL — troque 8888 por $PortaJupyter ao colar no navegador." -ForegroundColor Yellow
}
Write-Host " - Para encerrar quando terminar: pressione Ctrl+C duas vezes.`n"

docker run --rm `
    -v "${PWD}:/app" `
    -w /app `
    -p "127.0.0.1:${PortaJupyter}:8888" `
    -p "127.0.0.1:${PortaSparkUI}:4040" `
    $Imagem `
    jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root
