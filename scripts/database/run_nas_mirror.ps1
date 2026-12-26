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

if (-not (Test-MirrorNeighbor -Address $address -Expected $config.link)) {
    Test-Connection -ComputerName $address.ToString() -Count 1 -Quiet -ErrorAction SilentlyContinue | Out-Null
    if (-not (Test-MirrorNeighbor -Address $address -Expected $config.link)) {
        $record = @{ at=(Get-Date -Format o); status='away_or_unrecognized' } | ConvertTo-Json -Compress
        Add-Content -LiteralPath $history -Value $record -Encoding UTF8
        exit 3
    }
}

$env:PYTHONUTF8 = '1'
& $python -B (Join-Path $PSScriptRoot 'alphadb_nas_mirror.py') run
exit $LASTEXITCODE
