param([string]$Destination = "$PSScriptRoot/../.runtime/java")
$ErrorActionPreference = 'Stop'
$target = [System.IO.Path]::GetFullPath($Destination)
if (-not (Test-Path -LiteralPath "$target/bin/java.exe")) {
    $parent = Split-Path $target -Parent
    New-Item -ItemType Directory -Force -Path $parent | Out-Null
    $archive = Join-Path $parent 'jdk17.zip'
    Write-Host 'Downloading Eclipse Temurin JDK 17 from Adoptium...'
    Invoke-WebRequest -Uri 'https://api.adoptium.net/v3/binary/latest/17/ga/windows/x64/jdk/hotspot/normal/eclipse?project=jdk' -OutFile $archive
    $unpacked = Join-Path $parent 'jdk-unpacked'
    Expand-Archive -LiteralPath $archive -DestinationPath $unpacked -Force
    $jdk = Get-ChildItem -LiteralPath $unpacked -Directory | Select-Object -First 1
    if (-not $jdk -or -not (Test-Path -LiteralPath "$($jdk.FullName)/bin/java.exe")) { throw 'Invalid JDK archive' }
    Move-Item -LiteralPath $jdk.FullName -Destination $target
}
$env:JAVA_HOME = $target
$env:Path = "$target/bin;$env:Path"
& "$target/bin/java.exe" -version
if ($LASTEXITCODE -ne 0) { throw 'Java installation failed' }
Write-Host "JAVA_HOME=$target (current PowerShell session only)"
