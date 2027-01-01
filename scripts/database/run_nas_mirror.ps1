# Keep the enrolled LAN route first. A separately pinned desktop can relay offsite.
$ErrorActionPreference = 'Stop'
$profilePath = Join-Path $HOME '.alphahome\nas_mirror.json'
$config = Get-Content -LiteralPath $profilePath -Raw -Encoding UTF8 | ConvertFrom-Json
$address = [ipaddress]::Parse($config.target.host)
$history = Join-Path $config.spool 'network.jsonl'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'

function Test-MirrorNeighbor {
    param([ipaddress]$Address, [string]$Expected)
    $neighbors = @(Get-NetNeighbor -IPAddress $Address.ToString() -ErrorAction SilentlyContinue |
        Where-Object { $_.State -in 'Reachable','Stale','Delay','Probe' } |
        Select-Object -ExpandProperty LinkLayerAddress -Unique)
    if ($neighbors.Count -ne 1) { return $false }
    $hash = [Security.Cryptography.SHA256]::Create()
    try {
        $bytes = [Text.Encoding]::ASCII.GetBytes($neighbors[0].ToUpperInvariant())
        return [Convert]::ToBase64String($hash.ComputeHash($bytes)) -ceq $Expected
    } finally {
        $hash.Dispose()
    }
}

$env:PYTHONUTF8 = '1'
$entry = Join-Path $PSScriptRoot 'alphadb_nas_mirror.py'
$relayPin = Join-Path $HOME '.alphahome\nas_mirror_tailscale.json'
foreach ($delay in @(0, 30, 120)) {
    if ($delay) { Start-Sleep -Seconds $delay }
    $lan = Test-MirrorNeighbor -Address $address -Expected $config.link
    if (-not $lan) {
        Test-Connection -ComputerName $address.ToString() -Count 1 -Quiet -ErrorAction SilentlyContinue | Out-Null
        $lan = Test-MirrorNeighbor -Address $address -Expected $config.link
    }
    if ($lan) {
        $route = 'lan'
        & $python -B $entry scheduled
        $code = $LASTEXITCODE
    } elseif (Test-Path -LiteralPath $relayPin -PathType Leaf) {
        $route = 'tailscale_ssh'
        & $python -B $entry scheduled --tailscale
        $code = $LASTEXITCODE
    } else {
        $route = 'unavailable'
        $code = 3
    }
    $daily = Get-Item -LiteralPath (Join-Path $config.spool 'daily.json') -ErrorAction SilentlyContinue
    $late = ($null -eq $daily) -or ($daily.LastWriteTime -lt (Get-Date).AddHours(-24))
    $status = if ($route -eq 'unavailable') { 'away_or_unrecognized' }
              elseif ($code -ne 0) { 'failed' }
              elseif ($lan) { 'recognized' }
              else { 'tailscale_verified' }
    $record = @{ at=(Get-Date -Format o); status=$status; route=$route
                 overdue=$late; code=$code } | ConvertTo-Json -Compress
    Set-Content -LiteralPath (Join-Path $config.spool 'network_health.json') -Value $record -Encoding UTF8
    Add-Content -LiteralPath $history -Value $record -Encoding UTF8
    if ($code -ne 3 -or $route -eq 'unavailable') { exit $code }
}
exit $code
