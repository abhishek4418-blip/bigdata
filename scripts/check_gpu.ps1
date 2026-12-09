$ErrorActionPreference='Stop'
if (-not (Get-Command nvidia-smi -ErrorAction SilentlyContinue)) { throw 'NVIDIA driver/nvidia-smi not found.' }
nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    $dockerBin=Join-Path $env:LOCALAPPDATA 'Programs\DockerDesktop\resources\bin'
    if (Test-Path (Join-Path $dockerBin 'docker.exe')) { $env:Path="$dockerBin;$env:Path" }
}
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { throw 'Docker Desktop is not running.' }
docker run --rm --gpus all nvidia/cuda:12.4.1-base-ubuntu22.04 nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader
if ($LASTEXITCODE -ne 0) { throw 'Docker GPU passthrough check failed.' }
