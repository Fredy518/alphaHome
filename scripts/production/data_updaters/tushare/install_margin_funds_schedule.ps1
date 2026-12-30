param(
    [string]$At = '21:15',
    [switch]$Install
)
$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..\..\..\..')).Path
$pythonPath = (Resolve-Path -LiteralPath (Join-Path $repoRoot '.venv\Scripts\pythonw.exe')).Path
$taskName = 'AlphaHome-Tushare-Margin-Funds-Daily'
$arguments = '-B -X utf8 -m scripts.production.data_updaters.tushare.margin_funds_daily --origin scheduled'
$action = New-ScheduledTaskAction -Execute $pythonPath -Argument $arguments -WorkingDirectory $repoRoot
$trigger = New-ScheduledTaskTrigger -Daily -At $At
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2) -RestartCount 2 `
    -RestartInterval (New-TimeSpan -Minutes 30) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
$principal = New-ScheduledTaskPrincipal -UserId ([System.Security.Principal.WindowsIdentity]::GetCurrent().Name) `
    -LogonType Interactive -RunLevel Limited
$task = New-ScheduledTask -Action $action -Trigger $trigger -Settings $settings -Principal $principal `
    -Description 'AlphaHome Tushare daily margin statistics, collateral and CSRC fund filings with quality checks.'
if ($Install) {
    if (Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue) {
        throw 'Task already exists. Inspect its configuration before replacing it.'
    }
    Register-ScheduledTask -TaskName $taskName -InputObject $task | Select-Object TaskName,State
} else {
    [pscustomobject]@{TaskName=$taskName; Python=$pythonPath; Arguments=$arguments;
        WorkingDirectory=$repoRoot; At=$At; LogonType='Interactive'; StartWhenAvailable=$true}
}
