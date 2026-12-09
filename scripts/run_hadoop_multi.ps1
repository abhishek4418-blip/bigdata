param([switch]$SkipBuild, [switch]$SkipUpload)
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
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { throw 'Start Docker Desktop (WSL 2/Linux containers) first.' }
$manifest=Get-Content data/raw/manifest-multi.json -Raw | ConvertFrom-Json
if ($manifest.Count -ne 33) { throw "Expected 33 published months; found $($manifest.Count). Run python -m pipeline.download_multi first." }
$up=@('compose','up','-d')
if (-not $SkipBuild) { $up+='--build' }
Docker-Step ($up+@('namenode','datanode','hdfs-web','resourcemanager','nodemanager','client'))
$ready=$false
for($i=0;$i -lt 60;$i++) {
    $hdfs=& docker compose exec -T client hdfs dfsadmin -report 2>$null
    $safe=& docker compose exec -T client hdfs dfsadmin -safemode get 2>$null
    $yarn=& docker compose exec -T client yarn node -list 2>$null
    if (($hdfs -match 'Live datanodes \(1\)') -and ($safe -match 'OFF') -and ($yarn -match 'RUNNING')) { $ready=$true; break }
    Start-Sleep -Seconds 5
}
if (-not $ready) { throw 'HDFS/YARN is not ready. Inspect docker compose logs.' }
if (-not $SkipUpload) { Docker-Step @('compose','exec','-T','client','sh','scripts/upload_raw_multi.sh') }
Docker-Step @('compose','exec','-T','client','python3','scripts/make_pipeline_zip.py')
$stamp=Get-Date -Format 'yyyyMMdd-HHmmss'
$evidence="data/cluster-run-multi-$stamp.log"
& docker compose exec -T client spark-submit --master yarn --deploy-mode cluster --driver-memory 1g --executor-memory 1g --executor-cores 1 --num-executors 1 --conf spark.yarn.submit.waitAppCompletion=true --conf spark.yarn.appMasterEnv.PYSPARK_PYTHON=python3 --py-files data/pipeline.zip pipeline/spark_etl_multi.py *> $evidence
if ($LASTEXITCODE -ne 0) { Get-Content $evidence -Tail 35; throw "Multi-year Spark job failed. See $evidence" }
$applicationId=[regex]::Matches((Get-Content $evidence -Raw),'application_\d+_\d+') | ForEach-Object Value | Select-Object -Last 1
if (-not $applicationId) { throw "Spark returned without a YARN application ID. See $evidence" }
$status=& docker compose exec -T client yarn application -status $applicationId 2>&1
$status | Tee-Object -FilePath $evidence -Append
if ($LASTEXITCODE -ne 0 -or -not ($status -match 'Final-State\s*:\s*SUCCEEDED')) { throw "YARN application $applicationId failed. See $evidence" }
$listing=& docker compose exec -T client hdfs dfs -ls /taxi/silver-multi 2>&1
$listing | Tee-Object -FilePath $evidence -Append
if ($LASTEXITCODE -ne 0 -or -not ($listing -match 'Found 33 items')) { throw "Not all 33 month outputs are in HDFS. See $evidence" }
$local="data/processed_multi/$stamp"
Docker-Step @('compose','exec','-T','client','mkdir','-p',$local)
Docker-Step @('compose','exec','-T','client','hdfs','dfs','-get','/taxi/silver-multi/*',$local)
Docker-Step @('compose','exec','-T','client','python3','-m','pipeline.build_mart_multi','--processed',$local)
Docker-Step @('compose','exec','-T','client','python3','-m','pipeline.audit_multi','--application-id',$applicationId,'--evidence',$evidence)
Docker-Step @('compose','--profile','web','up','-d','api')
Docker-Step @('compose','restart','api')
Write-Host "33-month Hadoop/Spark ETL complete. YARN application: $applicationId. Evidence: $evidence"
Write-Host 'Dashboard: http://127.0.0.1:8000'
