<#
.SYNOPSIS
    Launcher praktis untuk menjalankan Prefect DPS tanpa Docker/WSL2.

.EXAMPLE
    .\run_prefect.ps1 -Action serve
    .\run_prefect.ps1 -Action status
    .\run_prefect.ps1 -Action dashboard
    .\run_prefect.ps1 -Action run -Flow local_report -Only artikel_size_value_26
    .\run_prefect.ps1 -Action run -Flow local_report -StartFrom stock_borken_aging
#>
param(
    [ValidateSet("serve", "status", "dashboard", "run")]
    [string]$Action = "status",

    [ValidateSet("cleanup", "daily_stock", "upsert", "sales_thru", "local_report", "all")]
    [string]$Flow = "all",

    [string]$Only = "",

    [string]$StartFrom = "",

    [int]$Year = 2026,

    [switch]$Force
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$PythonExe = Join-Path $ProjectRoot "..\Prefect-dps\.venv\Scripts\python.exe"

if (-not (Test-Path $PythonExe)) {
    $PythonExe = "python"
}

$ServeScript = Join-Path $ProjectRoot "prefect_flows\serve_all.py"
$DashboardHtml = Join-Path $ProjectRoot "logs\dashboard_monitor.html"

switch ($Action) {
    "status" {
        & $PythonExe $ServeScript --status
    }
    "dashboard" {
        & $PythonExe $ServeScript --status
        if (Test-Path $DashboardHtml) {
            Start-Process $DashboardHtml
        }
    }
    "serve" {
        & $PythonExe $ServeScript --serve
    }
    "run" {
        $ArgsList = @($ServeScript, "--run", $Flow, "--year", $Year)
        if ($Only -ne "") {
            $ArgsList += @("--only", $Only)
        }
        if ($StartFrom -ne "") {
            $ArgsList += @("--start-from", $StartFrom)
        }
        if ($Force) {
            $ArgsList += "--force"
        }
        & $PythonExe @ArgsList
    }
}
