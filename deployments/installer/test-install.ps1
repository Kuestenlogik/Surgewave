<#
.SYNOPSIS
    Installs the MSI on this machine and checks what it installed. For a disposable machine: it needs an elevated shell
    and leaves the broker's configuration and data behind.

.EXAMPLE
    .\test-install.ps1 surgewave-1.0.0-win-x64.msi
#>
param([Parameter(Mandatory)][string]$Package)

$ErrorActionPreference = "Stop"
$Package = (Resolve-Path $Package).Path
$Root = "$env:ProgramFiles\Surgewave"
$Config = "$Root\broker\appsettings.json"
$Log = "$env:TEMP\surgewave-msi.log"

function Stop-WithDiagnostics([string]$What) {
    Get-Service SurgewaveBroker -ErrorAction SilentlyContinue | Format-List | Out-Host
    Get-WinEvent -FilterHashtable @{ LogName = 'Application', 'System'; StartTime = (Get-Date).AddMinutes(-10) } -ErrorAction SilentlyContinue |
        Where-Object { $_.Message -match 'surgewave' } | Select-Object -First 10 | Format-List TimeCreated, ProviderName, Message | Out-Host
    if (Test-Path $Log) { Get-Content $Log -Tail 60 | Out-Host }
    throw "FAILED: $What"
}

function Assert-That([string]$What, [bool]$Holds) {
    if (-not $Holds) { Stop-WithDiagnostics $What }
    Write-Host "ok: $What" -ForegroundColor Green
}

function Wait-Healthy([string]$What, [string]$Url) {
    foreach ($attempt in 1..60) {
        try { Invoke-RestMethod $Url -TimeoutSec 5 | Out-Null; Write-Host "ok: $What" -ForegroundColor Green; return }
        catch { Start-Sleep -Seconds 1 }
    }
    Stop-WithDiagnostics $What
}

function Invoke-Installer([string]$Verb) {
    (Start-Process msiexec -ArgumentList "$Verb `"$Package`" /qn /norestart /l*v `"$Log`"" -Wait -PassThru).ExitCode
}

Assert-That "the installer succeeds" ((Invoke-Installer "/i") -eq 0)
Assert-That "the service runs" ((Get-Service SurgewaveBroker).Status -eq "Running")
Wait-Healthy "the broker is ready on the port the documentation names" "http://localhost:9093/health/ready"
Assert-That "the broker keeps its data in $Root\data" (Test-Path "$Root\data\cluster.id")

# The documented file is the one that is read.
(Get-Content $Config -Raw).Replace("localhost:9093", "localhost:19093").Replace('"GrpcPort": 9093', '"GrpcPort": 19093') |
    Set-Content $Config
Restart-Service SurgewaveBroker
Wait-Healthy "a port changed in $Config is the one in use" "http://localhost:19093/health/ready"

Assert-That "the removal succeeds" ((Invoke-Installer "/x") -eq 0)
Assert-That "the service is gone" ($null -eq (Get-Service SurgewaveBroker -ErrorAction SilentlyContinue))
Assert-That "the broker is gone" (-not (Test-Path "$Root\broker\surgewave-broker.exe"))
Assert-That "the operator's configuration stays" ((Get-Content $Config -Raw).Contains("19093"))

# And it is what a new installation runs on.
Assert-That "a second installation succeeds" ((Invoke-Installer "/i") -eq 0)
Wait-Healthy "it keeps the operator's configuration" "http://localhost:19093/health/ready"
Assert-That "the second removal succeeds" ((Invoke-Installer "/x") -eq 0)
