param([switch]$SkipBuild)
$ErrorActionPreference='Stop'
Set-Location "$PSScriptRoot/.."
function Docker-Step([string[]]$Arguments) {
    & docker @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Docker step failed: $($Arguments -join ' ')" }
}
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dockerBin=Join-Path $env:LOCALAPPDATA 'Programs\DockerDesktop\resources\bin'
    if (Test-Path (Join-Path $dockerBin 'docker.exe')) { $env:Path="$dockerBin;$env:Path" }
}
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { throw 'Install and start Docker Desktop (Linux containers) first.' }
$upArgs=@('compose','up','-d')
if (-not $SkipBuild) { $upArgs+='--build' }
Docker-Step ($upArgs+@('namenode','datanode','hdfs-web','resourcemanager','nodemanager','client'))
$ready=$false
for($i=0;$i -lt 60;$i++) {
    $hdfs=& docker compose exec -T client hdfs dfsadmin -report 2>$null
    $safeMode=& docker compose exec -T client hdfs dfsadmin -safemode get 2>$null
    $yarn=& docker compose exec -T client yarn node -list 2>$null
    if (($hdfs -match 'Live datanodes \(1\)') -and ($safeMode -match 'OFF') -and ($yarn -match 'RUNNING')) { $ready=$true;break }
    Start-Sleep -Seconds 5
}
if (-not $ready) { throw 'Cluster is not ready. Inspect docker compose logs.' }
Docker-Step @('compose','exec','-T','client','python3','-m','pipeline.download')
Docker-Step @('compose','exec','-T','client','hdfs','dfs','-mkdir','-p','/taxi/raw','/taxi/yarn-logs')
Docker-Step @('compose','exec','-T','client','hdfs','dfs','-put','-f','data/raw/yellow_tripdata_2024-01.parquet','data/raw/taxi_zone_lookup.csv','/taxi/raw/')
$stamp=Get-Date -Format 'yyyyMMdd-HHmmss'
$evidence="data/cluster-run-$stamp.log"
$submitOutput = & docker compose exec -T client spark-submit --master yarn --deploy-mode cluster --driver-memory 1g --executor-memory 1g --executor-cores 1 --num-executors 1 --conf spark.yarn.submit.waitAppCompletion=true --conf spark.yarn.appMasterEnv.PYSPARK_PYTHON=python3 pipeline/spark_etl.py 2>&1
$submitOutput | Tee-Object -FilePath $evidence
if ($LASTEXITCODE -ne 0) { throw "Spark on YARN failed. See $evidence" }
$applicationId = [regex]::Matches(($submitOutput -join "`n"),'application_\d+_\d+') | ForEach-Object Value | Select-Object -Last 1
if (-not $applicationId) { throw "Spark finished but no YARN application ID was found. See $evidence" }
$applicationStatus = & docker compose exec -T client yarn application -status $applicationId 2>&1
$applicationStatus | Tee-Object -FilePath $evidence -Append
if ($LASTEXITCODE -ne 0 -or -not ($applicationStatus -match 'Final-State\s*:\s*SUCCEEDED')) { throw "YARN application $applicationId did not succeed. See $evidence" }
$hdfsClean = & docker compose exec -T client hdfs dfs -count /taxi/silver/2024-01/clean 2>&1
$hdfsQuality = & docker compose exec -T client hdfs dfs -count /taxi/silver/2024-01/quality 2>&1
if ($LASTEXITCODE -ne 0 -or -not $hdfsClean -or -not $hdfsQuality) { throw "HDFS output is missing. See $evidence" }
$hdfsClean | Tee-Object -FilePath $evidence -Append
$hdfsQuality | Tee-Object -FilePath $evidence -Append
$local="data/processed/$stamp"
Docker-Step @('compose','exec','-T','client','mkdir','-p',$local)
Docker-Step @('compose','exec','-T','client','hdfs','dfs','-get','/taxi/silver/2024-01/clean',"$local/clean")
Docker-Step @('compose','exec','-T','client','hdfs','dfs','-get','/taxi/silver/2024-01/quality',"$local/quality")
Docker-Step @('compose','exec','-T','client','python3','-m','pipeline.build_mart','--processed',$local)
Docker-Step @('compose','exec','-T','client','python3','-m','pipeline.audit_cluster','--application-id',$applicationId,'--evidence',$evidence)
Write-Host "Hadoop/Spark ETL complete. YARN application: $applicationId. Evidence: $evidence"
Write-Host 'Start ./scripts/start_demo.ps1 or docker compose --profile web up -d api'
