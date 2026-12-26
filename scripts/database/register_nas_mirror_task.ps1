$ErrorActionPreference='Stop'
$task = 'AlphaHome-NAS-Mirror'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$script = Join-Path $root 'scripts\database\run_nas_mirror.ps1'
$profileFile=Join-Path $HOME '.alphahome\nas_mirror.json'
if (-not (Test-Path -LiteralPath $profileFile)) { throw 'No enrolled NAS mirror' }
if (Get-ScheduledTask -TaskName $task -ErrorAction SilentlyContinue) {throw 'Name in use'}
$action=New-ScheduledTaskAction -Execute "$env:SystemRoot\System32\WindowsPowerShell\v1.0\powershell.exe" -Argument ('-NoProfile -NonInteractive -WindowStyle Hidden -File "'+$script+'"') -WorkingDirectory $root
$who=[Security.Principal.WindowsIdentity]::GetCurrent().Name
$principal=New-ScheduledTaskPrincipal -UserId $who -LogonType Interactive -RunLevel Limited
$timer=New-ScheduledTaskTrigger -Once -At (Get-Date).AddHours(2) -RepetitionInterval (New-TimeSpan -Hours 2)
$login=New-ScheduledTaskTrigger -AtLogOn -User $who
$options=New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Hours 18)
Register-ScheduledTask -TaskName $task -Description 'Checked local AlphaDB to home NAS mirror. Resume an interrupted batch on return.' -Action $action -Trigger @($timer,$login) -Settings $options -Principal $principal | Select-Object TaskName,State
Start-ScheduledTask -TaskName $task
