# Interactive user scheduled task. Use only the enrolled home network endpoint.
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
foreach ($delay in @(0, 30, 120)) {
    if ($delay) { Start-Sleep -Seconds $delay }
    if (-not (Test-MirrorNeighbor -Address $address -Expected $config.link)) {
        Test-Connection -ComputerName $address.ToString() -Count 1 -Quiet -ErrorAction SilentlyContinue | Out-Null
        if (-not (Test-MirrorNeighbor -Address $address -Expected $config.link)) {
            $daily = Get-Item -LiteralPath (Join-Path $config.spool 'daily.json') -ErrorAction SilentlyContinue
            $late = ($null -eq $daily) -or ($daily.LastWriteTime -lt (Get-Date).AddHours(-24))
            $record = @{ at=(Get-Date -Format o); status='away_or_unrecognized'; overdue=$late } | ConvertTo-Json -Compress
            Set-Content -LiteralPath (Join-Path $config.spool 'network_health.json') -Value $record -Encoding UTF8
            Add-Content -LiteralPath $history -Value $record -Encoding UTF8
            exit 3
        }
    }
    $record = @{ at=(Get-Date -Format o); status='recognized' } | ConvertTo-Json -Compress
    Set-Content -LiteralPath (Join-Path $config.spool 'network_health.json') -Value $record -Encoding UTF8
    & $python -B $entry scheduled
    if ($LASTEXITCODE -ne 3) { exit $LASTEXITCODE }
}
exit $LASTEXITCODE
