$ErrorActionPreference = 'Stop'
Set-Location "$PSScriptRoot/.."
$env:JAVA_HOME = [System.IO.Path]::GetFullPath("$PSScriptRoot/../.runtime/java")
if (-not (Test-Path "$env:JAVA_HOME/bin/java.exe")) { throw 'Run ./scripts/install_java.ps1 first' }
$env:Path = "$env:JAVA_HOME/bin;$env:Path"
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:PYSPARK_PYTHON = [System.IO.Path]::GetFullPath('.venv/Scripts/python.exe')
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$env:SPARK_SUBMIT_OPTS = '-Duser.timezone=UTC'
$env:PYTHONIOENCODING = 'utf-8'
$env:PYTHONUTF8 = '1'
$env:TEMP = [System.IO.Path]::GetFullPath('.runtime/tmp')
$env:TMP = $env:TEMP
New-Item -ItemType Directory -Force -Path $env:TEMP | Out-Null
& ./.venv/Scripts/spark-submit.cmd --master 'local[2]' --driver-memory 2g --conf 'spark.driver.host=127.0.0.1' --conf 'spark.driver.bindAddress=127.0.0.1' pipeline/spark_etl.py --input data/raw/yellow_tripdata_2024-01.parquet --zones data/raw/taxi_zone_lookup.csv --verify-only --report data/spark_verification.json
if ($LASTEXITCODE -ne 0) { throw 'Spark verification failed' }
& ./.venv/Scripts/python.exe -m pipeline.verify_results
if ($LASTEXITCODE -ne 0) { throw 'Spark and DuckDB parity check failed' }
