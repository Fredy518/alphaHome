param([switch]$Install)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '../..')).Path
$python = (Resolve-Path -LiteralPath (Join-Path $root '.venv/Scripts/python.exe')).Path
$name = 'AlphaHome-TinySoft-Quality-Daily'
if ((Get-TimeZone).Id -ne 'China Standard Time') { throw 'Expected Shanghai time' }
$action = New-ScheduledTaskAction -Execute $python -Argument '-B -m scripts.maintenance.daily_scope_job --apply --scheduled' -WorkingDirectory $root
$trigger = New-ScheduledTaskTrigger -Daily -At '02:30'
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew `
    -ExecutionTimeLimit (New-TimeSpan -Hours 3) -RestartCount 3 `
    -RestartInterval (New-TimeSpan -Minutes 45) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
$principal = New-ScheduledTaskPrincipal -UserId ([System.Security.Principal.WindowsIdentity]::GetCurrent().Name) `
    -LogonType Interactive -RunLevel Limited
$task = New-ScheduledTask -Action $action -Trigger $trigger -Settings $settings -Principal $principal `
    -Description 'Catch up TinySoft daily coverage, verify AlphaDB quality and save receipts.'
if ($Install) {
    if (Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue) { throw 'Task exists' }
    Register-ScheduledTask -TaskName $name -InputObject $task | Select-Object TaskName,State
} else { $task.Actions }
