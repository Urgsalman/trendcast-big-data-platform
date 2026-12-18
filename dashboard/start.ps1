param([int]$Port=8501)
$ErrorActionPreference='Stop'
$python = Join-Path $PSScriptRoot '../.venv/Scripts/python.exe'
Push-Location $PSScriptRoot
try {
    & $python -m streamlit run app.py --server.address=127.0.0.1 --server.port=$Port --server.headless=true
    exit $LASTEXITCODE
} finally { Pop-Location }
