param(
    [Parameter(Mandatory=$true)][string]$Python,
    [string]$At = '09:05',
    [switch]$Install
)
$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..\..')).Path
$pythonPath = (Resolve-Path -LiteralPath $Python).Path
$taskName = 'AlphaHome-Fund-Pools-Daily'
$arguments = '-m alphahome.curation.fund_pools --execute --scheduled'
$action = New-ScheduledTaskAction -Execute $pythonPath -Argument $arguments -WorkingDirectory $repoRoot
$trigger = New-ScheduledTaskTrigger -Daily -At $At
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew `
    -ExecutionTimeLimit (New-TimeSpan -Hours 6) -RestartCount 2 `
    -RestartInterval (New-TimeSpan -Minutes 30) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
$principal = New-ScheduledTaskPrincipal -UserId ([System.Security.Principal.WindowsIdentity]::GetCurrent().Name) `
    -LogonType Interactive -RunLevel Limited
$task = New-ScheduledTask -Action $action -Trigger $trigger -Settings $settings -Principal $principal `
    -Description 'AlphaHome 内部维护场内、场外基金可投池；保存计划、结果与失败回执。'
if ($Install) {
    if (Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue) {
        throw 'The task already exists; inspect it before replacing its configuration.'
    }
    Register-ScheduledTask -TaskName $taskName -InputObject $task | Select-Object TaskName,State
} else {
    [pscustomobject]@{TaskName=$taskName; Python=$pythonPath; Arguments=$arguments;
        WorkingDirectory=$repoRoot; At=$At; LogonType='Interactive'; StartWhenAvailable=$true}
}
