# Run after the first approved import. Existing AlphaHome schedules remain intact.
[CmdletBinding()]
param([switch]$StartNow)
$ErrorActionPreference = 'Stop'
$name = 'AlphaHome-KenFrench-P0-Monthly'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$python = (Resolve-Path (Join-Path $root '.venv\Scripts\pythonw.exe')).Path
$script = (Resolve-Path (Join-Path $PSScriptRoot 'kenfrench_p0.py')).Path
if (-not (Test-Path -LiteralPath (Join-Path $HOME '.alphahome\nas_mirror.json'))) {
    throw 'Missing local AlphaDB enrollment'
}
if (Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue) {
    throw 'Task already exists'
}
$who = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$action = New-ScheduledTaskAction -Execute $python -WorkingDirectory $root -Argument (
    '-I -B -X utf8 "' + $script + '" --scheduled')
$principal = New-ScheduledTaskPrincipal -UserId $who -LogonType Interactive -RunLevel Limited
$trigger = New-ScheduledTaskTrigger -Daily -At '12:55'
$options = @{
    MultipleInstances = 'IgnoreNew'
    StartWhenAvailable = $true
    Hidden = $true
    AllowStartIfOnBatteries = $true
    DontStopIfGoingOnBatteries = $true
    ExecutionTimeLimit = (New-TimeSpan -Minutes 40)
    RestartCount = 2
    RestartInterval = (New-TimeSpan -Minutes 45)
}
$task = @{
    TaskName = $name
    Principal = $principal
    Trigger = $trigger
    Settings = (New-ScheduledTaskSettingsSet @options)
    Action = $action
    Description = 'US monthly release. Daily FF3 check, Wednesday full check, append verified revisions only.'
}
Register-ScheduledTask @task | Select-Object TaskName,State
if ($StartNow) { Start-ScheduledTask -TaskName $name }
