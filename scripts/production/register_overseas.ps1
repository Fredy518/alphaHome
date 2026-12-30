# Laptop only. Activate from a verified bootstrap receipt. Does not touch old jobs.
[CmdletBinding()]
param([switch]$StartNow)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$python = (Resolve-Path (Join-Path $root '.venv\Scripts\pythonw.exe')).Path
$consolePython = (Resolve-Path (Join-Path $root '.venv\Scripts\python.exe')).Path
$store = & $consolePython -I -B -m alphahome.overseas --root
if ($LASTEXITCODE -ne 0 -or -not $store) {throw 'Unable to resolve overseas data root'}
if (-not (Test-Path -LiteralPath (Join-Path $store 'last_success.json'))) {throw 'Missing verified bootstrap state'}
if (-not (Test-Path -LiteralPath (Join-Path $store 'worker\Scripts\python.exe'))) {throw 'Missing worker environment'}
$name = 'AlphaHome-Overseas-Laptop'
if (Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue) { throw 'Task exists' }
$who = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$action = New-ScheduledTaskAction -Execute $python -WorkingDirectory $root -Argument '-I -B -X utf8 -m alphahome.overseas --scheduled'
$settings = @{
    Hidden = $true
    StartWhenAvailable = $true
    MultipleInstances = 'IgnoreNew'
    AllowStartIfOnBatteries = $true
    DontStopIfGoingOnBatteries = $true
    ExecutionTimeLimit = (New-TimeSpan -Hours 3)
    RestartCount = 1
    RestartInterval = (New-TimeSpan -Minutes 45)
}
$params = @{
    TaskName = $name
    Principal = New-ScheduledTaskPrincipal -UserId $who -LogonType Interactive -RunLevel Limited
    Action = $action
    Trigger = New-ScheduledTaskTrigger -Daily -At '13:40'
    Settings = New-ScheduledTaskSettingsSet @settings
    Description = 'AlphaHome local editions only. Check weekly and 30-day calendars. No remote publishing.'
}
Register-ScheduledTask @params | Select-Object TaskName,State
if ($StartNow) { Start-ScheduledTask -TaskName $name }
