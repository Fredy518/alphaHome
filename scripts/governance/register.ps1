[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Runtime,
    [Parameter(Mandatory)][string]$StateRoot,
    [Parameter(Mandatory)][ValidatePattern('^[0-9a-fA-F]{64}$')][string]$Binding,
    [ValidateSet('Preview','Install','Rollback')][string]$Mode='Preview',
    [ValidateSet('morning','macro')][string]$Scope='morning'
)
$ErrorActionPreference = 'Stop'
$repo=(Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..\..')).Path
$state=(Resolve-Path -LiteralPath $StateRoot).Path
$exe=(Resolve-Path -LiteralPath (Join-Path $Runtime 'Scripts\pythonw.exe')).Path
$console=(Resolve-Path -LiteralPath (Join-Path $Runtime 'Scripts\python.exe')).Path
$launcher=(Resolve-Path -LiteralPath (Join-Path $PSScriptRoot 'launch.py')).Path
if ($repo.StartsWith('\\') -or $state.StartsWith('\\') -or $exe.StartsWith('\\')) {throw 'Local runtime required'}
if ($Mode -ne 'Rollback') {
    & $console -B -I -X utf8 $launcher --action preflight --state $state --expect $Binding --scope $Scope
    if ($LASTEXITCODE -ne 0) {throw 'Target validation failed'}
    if ((Get-TimeZone).Id -ne 'China Standard Time') {throw 'Asia/Shanghai schedule required'}
}
$specs=[ordered]@{ early='04:40'; repair='05:25'; report='08:15'; heartbeat='08:32'; settle='11:32' }
if ($Scope -eq 'macro') { $specs=[ordered]@{ macro='03:35' } }
$plan=@(foreach ($key in $specs.Keys) {
    $name="AlphaHome-Governance-$key"
    $argsString=('-B -I -X utf8 "{0}" --state "{1}" --action {2} --expect {3}' -f $launcher,$state,$key,$Binding)
    if ($Scope -eq 'macro') { $argsString=('-B -I -X utf8 "{0}" --scope macro --state "{1}" --action {2} --expect {3}' -f $launcher,$state,$key,$Binding) }
    $old=Get-ScheduledTask -TaskName $name -TaskPath '\' -ErrorAction SilentlyContinue
    $match=$old -and $old.Actions.Count -eq 1 -and $old.Actions[0].Execute -eq $exe -and $old.Actions[0].WorkingDirectory -eq $repo -and $old.Actions[0].Arguments -ceq $argsString
    if ($old -and !$match) { throw "Unmanaged task with matching name: $name" }
    if ($old -and $old.State -eq 'Running' -and $Mode -eq 'Rollback') {throw "Still running: $name"}
    [pscustomobject]@{Name=$name;At=$specs[$key];Arguments=$argsString;Exists=[bool]$old;ReadOnly=($key -notin @('early','repair','macro'))}
})
if ($Mode -eq 'Install') {
    $identity=[System.Security.Principal.WindowsIdentity]::GetCurrent().Name
    $principal=New-ScheduledTaskPrincipal -UserId $identity -LogonType Interactive -RunLevel Limited
    $installed=@()
    try {
        foreach ($job in $plan) {
            if ($job.Exists) { continue }
            $action=New-ScheduledTaskAction -Execute $exe -Argument $job.Arguments -WorkingDirectory $repo
            $when=[datetime]::Today.Add([timespan]::Parse($job.At))
            if ($when -le [datetime]::Now) { $when=$when.AddDays(1) }
            $trigger=New-ScheduledTaskTrigger -Daily -At $when
            $options=New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable:$job.ReadOnly -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 24)
            $inputTask=New-ScheduledTask -Action $action -Principal $principal -Trigger $trigger -Settings $options -Description 'AlphaHome laptop governance. Bound release and target. No remote operations.'
            Register-ScheduledTask -TaskName $job.Name -TaskPath '\' -InputObject $inputTask | Out-Null
            $installed+=$job.Name
            $task=Get-ScheduledTask -TaskName $job.Name -TaskPath '\'
            if ($task.Actions[0].Arguments -cne $job.Arguments -or $task.State -eq 'Disabled') { throw "Registration failed: $($job.Name)" }
        }
    } catch {
        foreach($registered in $installed) {
            $check=Get-ScheduledTask -TaskName $registered -TaskPath '\'
            if ($check.Actions[0].Execute -eq $exe -and $check.Actions[0].Arguments -in $plan.Arguments -and $check.State -ne 'Running') {
                Unregister-ScheduledTask -TaskName $registered -TaskPath '\' -Confirm:$false
            }
        }
        throw
    }
}
if ($Mode -eq 'Rollback') {
    foreach ($job in $plan) {
        if ($job.Exists) {
            $check=Get-ScheduledTask -TaskName $job.Name -TaskPath '\'
            if ($check.State -eq 'Running' -or $check.Actions[0].Execute -ne $exe -or $check.Actions[0].Arguments -cne $job.Arguments) {throw 'Task was changed'}
            Unregister-ScheduledTask -TaskName $job.Name -TaskPath '\' -Confirm:$false
        }
    }
}
$plan | Select-Object Name,At,ReadOnly,Exists
