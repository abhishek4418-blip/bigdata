param([switch]$Rebuild, [switch]$NoBrowser, [int]$Port=8000)
$ErrorActionPreference = 'Stop'
Set-Location "$PSScriptRoot/.."
$env:PYTHONUTF8 = '1'
$env:PYTHONIOENCODING = 'utf-8'
if (-not (Test-Path '.venv/Scripts/python.exe')) {
    $systemPython = Get-Command python -ErrorAction SilentlyContinue
    if (-not $systemPython) { throw 'Install Python 3.10+ first, then rerun this script.' }
    & python -m venv .venv
    if ($LASTEXITCODE -ne 0) { throw 'Cannot create Python environment. Install Python 3.10+.' }
}
& ./.venv/Scripts/python.exe -m pip install -r requirements.txt --disable-pip-version-check
if ($LASTEXITCODE -ne 0) { throw 'Dependency installation failed' }
if ($Rebuild -and (Test-Path data/build_report_multi.json)) {
    $report=Get-Content data/build_report_multi.json -Raw | ConvertFrom-Json
    if ($report.processed_dir -and (Test-Path $report.processed_dir)) {
        & ./.venv/Scripts/python.exe -m pipeline.build_mart_multi --processed $report.processed_dir
        if ($LASTEXITCODE -ne 0) { throw 'Multi-year mart rebuild failed. Stop other API processes first.' }
    } else {
        Write-Host 'Multi-year Parquet is not present; rebuilding the January 2024 demo mart.'
        & ./.venv/Scripts/python.exe -m pipeline.download
        if ($LASTEXITCODE -ne 0) { throw 'Dataset download failed' }
        & ./.venv/Scripts/python.exe -m pipeline.build_mart
        if ($LASTEXITCODE -ne 0) { throw 'Data build failed. Stop other API processes before rebuilding.' }
    }
} elseif (-not (Test-Path data/taxi_multi.duckdb) -and ($Rebuild -or -not (Test-Path data/taxi.duckdb))) {
    & ./.venv/Scripts/python.exe -m pipeline.download
    if ($LASTEXITCODE -ne 0) { throw 'Dataset download failed' }
    & ./.venv/Scripts/python.exe -m pipeline.build_mart
    if ($LASTEXITCODE -ne 0) { throw 'Data build failed. Stop other API processes before rebuilding.' }
}
Write-Host "Dashboard: http://127.0.0.1:$Port | API: http://127.0.0.1:$Port/docs"
if (-not $NoBrowser) { Start-Process "http://127.0.0.1:$Port" }
& ./.venv/Scripts/python.exe -m uvicorn backend.main:app --host 127.0.0.1 --port $Port
