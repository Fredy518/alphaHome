# Post-handover installation only. No rebinds and no edits to existing jobs.
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$StatePath,
    [Parameter(Mandatory)][ValidatePattern('^[0-9a-f]{64}$')][string]$Expected,
    [Parameter(Mandatory)][string]$Interpreter,
    [switch]$Install
)
$ErrorActionPreference = 'Stop'
$project = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..\..')).Path
$state = (Resolve-Path -LiteralPath $StatePath).Path
$python = (Resolve-Path -LiteralPath $Interpreter).Path
$name = 'AlphaHome-Collection-World'
$module = 'alphahome.governance.collection_task'
$inventory = Get-Content -LiteralPath (Join-Path $state 'intake.json') -Raw -Encoding UTF8 | ConvertFrom-Json
$times = @($inventory.obligations | Where-Object { $_.schedule } |
    ForEach-Object { $_.schedule.start } | Sort-Object -Unique)
if (!$times.Count) { throw 'empty_schedule' }
# Missed polls, slow sources and recovery use the same journal and actual time.
$times = @($times + @('07:55','08:20','09:20','11:20','15:35','18:30','21:00') | Sort-Object -Unique)
if (!$Install) { $times; return }
if ($env:COMPUTERNAME -ne 'DeskPC-2110') { throw 'wrong_site' }
if (Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue) { throw 'already_installed' }
& $python -I -B -m $module --state $state --expect $Expected --preflight
if ($LASTEXITCODE -ne 0) { throw 'handover_not_approved' }
$action = New-ScheduledTaskAction -Execute $python -WorkingDirectory $project -Argument (
    '-I -B -X utf8 -m {0} --state "{1}" --expect {2}' -f $module,$state,$Expected)
$triggers = @($times | ForEach-Object { New-ScheduledTaskTrigger -Daily -At $_ })
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Hours 3)
$who = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$principal = New-ScheduledTaskPrincipal -UserId $who -LogonType Interactive -RunLevel Limited
Register-ScheduledTask -TaskName $name -Action $action -Trigger $triggers -Settings $settings -Principal $principal
