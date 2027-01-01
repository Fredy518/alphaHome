# Single laptop, limited user. No credentials, changes to other jobs or desktop activation.
[CmdletBinding()]
param([Parameter(Mandatory)][string]$Store, [switch]$StartNow)
$ErrorActionPreference = 'Stop'
if ($env:COMPUTERNAME -ne 'R9000X' -or (Get-TimeZone).Id -ne 'China Standard Time') {
    throw 'Wrong host or clock'
}
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$python = (Resolve-Path (Join-Path $repo '.venv\Scripts\pythonw.exe')).Path
$Store = (Resolve-Path -LiteralPath $Store).Path
$cfg = Get-Content -Raw -LiteralPath (Join-Path $Store 'target.json') | ConvertFrom-Json
$ok = Get-Content -Raw -LiteralPath (Join-Path $Store 'accepted.json') | ConvertFrom-Json
if ($ok.status -ne 'accepted' -or $ok.after_rows -lt 8550 -or ($cfg.symbols -join ',') -ne 'URTH,PBUS,IDEV') {
    throw 'Need accepted bootstrap'
}
$name = 'AlphaHome-ETF-Close-Laptop'
if (Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue) { throw 'Already registered' }
$who = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$argsLine = '-E -s -B -X utf8 -m scripts.production.etf_close --apply --root "' + $Store + '"'
$task = @{
    TaskName = $name
    Principal = New-ScheduledTaskPrincipal -UserId $who -LogonType Interactive -RunLevel Limited
    Action = New-ScheduledTaskAction -Execute $python -WorkingDirectory $repo -Argument $argsLine
    Trigger = @('06:35','07:45','13:30') | ForEach-Object { New-ScheduledTaskTrigger -Daily -At $_ }
    Settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Minutes 20)
    Description = 'USD ETF close URTH PBUS IDEV. Same-session retries skip accepted data. Retire before desktop world_close.'
}
Register-ScheduledTask @task | Select-Object TaskName,State
if ($StartNow) { Start-ScheduledTask -TaskName $name }
