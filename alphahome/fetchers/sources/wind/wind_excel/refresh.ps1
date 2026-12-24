param([Parameter(Mandatory=$true)][string]$RequestFile,
      [Parameter(Mandatory=$true)][string]$OutputFile)
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
$request = Get-Content -LiteralPath $RequestFile -Encoding UTF8 -Raw | ConvertFrom-Json

function Test-WindResponse {
    if ($excel.CalculationState -ne 0) { return $false }
    switch ($request.kind) {
        'wss' {
            foreach ($value in $range.Value2) {
                if (($null -eq $value -and -not $request.allow_blank) -or "$value" -match 'Fetching|#GETTING_DATA|^#BUSY!') {
                    return $false
                }
            }
        }
        'table' {
            $anchor = $sheet.Cells.Item(1,1)
            if ($anchor.Text -match '^#(NAME\?|REF!|VALUE!|N/A)') { throw "Excel error: $($anchor.Text)" }
            if (($null -eq $anchor.Value2 -and -not $request.allow_blank) -or $anchor.Text -match 'Fetching|#GETTING_DATA|^#BUSY!') { return $false }
        }
        'wsd' {
            for ($i = 0; $i -lt $request.formulas.Count; $i++) {
                $anchor = $sheet.Cells.Item(1, 3*$i+1)
                $value = $anchor.Value2
                if ($anchor.Text -match '^#(NAME\?|REF!|VALUE!|N/A)') {
                    throw "WSD error at series $($i+1): $($anchor.Text)"
                }
                if ($value -is [string] -and $value -match '^[\u4e00-\u9fff]+' -and $value -notmatch '\u6b63\u5728') {
                    throw "WSD series $($i+1): $value"
                }
                if (-not (($value -is [double] -and $value -gt 0) -or
                           "$value" -match '^\d{4}[-/]\d{1,2}[-/]\d{1,2}$')) {
                    return $false
                }
            }
        }
        'edb' {
            if ($sheet.UsedRange.Rows.Count -lt 10) { return $false }
            for ($i = 0; $i -lt $request.codes.Count; $i++) {
                if ($sheet.Cells.Item(6, $i+2).Text -ne $request.codes[$i]) { return $false }
            }
        }
    }
    return $true
}

# Serialize across research processes in this Windows session. Never attach to a user workbook.
$gate = [Threading.Mutex]::new($false, 'Local\WindExcelPythonRefresh')
$locked = $false
$excel = $null
$book = $null
$privateProcess = $null
try {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    try { $locked = $gate.WaitOne([TimeSpan]::FromSeconds($request.timeout)) }
    catch [Threading.AbandonedMutexException] { $locked = $true }
    if (-not $locked) { throw 'Another Wind Excel batch is busy. Increase timeout or retry later.' }
    # Some WSET/WSI add-ins keep a COM reference after Quit. Only track a
    # newly created server matched to this exact Application.Hwnd.
    $track = $request.kind -eq 'table' -and $request.formulas[0] -match '^=W(SET|SI)\('
    if ($track) {
        Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class ExcelWindowOwner {
    [DllImport("user32.dll")]
    public static extern uint GetWindowThreadProcessId(IntPtr hWnd, out uint id);
}
'@
        $prior = @(Get-Process -Name EXCEL -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Id)
        $started = Get-Date
    }
    $excel = New-Object -ComObject Excel.Application
    if ($track) {
        [uint32]$ownerId = 0
        [void][ExcelWindowOwner]::GetWindowThreadProcessId([IntPtr]$excel.Hwnd,[ref]$ownerId)
        $candidate = Get-Process -Id $ownerId -ErrorAction SilentlyContinue
        if ($candidate -and $candidate.ProcessName -eq 'EXCEL' -and $ownerId -notin $prior -and
            $candidate.StartTime -ge $started -and -not $excel.Visible -and $excel.Workbooks.Count -eq 0) {
            $privateProcess = $candidate
        }
    }
    $excel.Visible = $false
    $excel.DisplayAlerts = $false
    if ($request.kind -eq 'edb') {
        $path = Join-Path (Split-Path -Parent $RequestFile) 'request.xlsx'
        $book = $excel.Workbooks.Open($path, 0, $false)
    } else {
        $book = $excel.Workbooks.Add()
    }
    $sheet = $book.Worksheets.Item(1)
    switch ($request.kind) {
        'wss' {
            $rows = [int]$request.rows
            $cols = [int]$request.cols
            $matrix = New-Object 'object[,]' $rows,$cols
            for ($i = 0; $i -lt $rows; $i++) {
                for ($j = 0; $j -lt $cols; $j++) {
                    $matrix[$i,$j] = $request.formulas[$i*$cols+$j]
                }
            }
            $range = $sheet.Range($sheet.Cells.Item(1,1), $sheet.Cells.Item($rows,$cols))
            $range.Formula = $matrix
            Start-Sleep -Seconds 2
        }
        'wsd' {
            for ($i = 0; $i -lt $request.formulas.Count; $i++) {
                $sheet.Cells.Item(1,3*$i+1).Formula = $request.formulas[$i]
            }
        }
        'edb' { }
        'table' { $sheet.Range('A1').Formula = $request.formulas[0] }
        default { throw 'Unknown Wind request.' }
    }

    $previousSize = -1
    $calculated = $false
    while ($timer.Elapsed.TotalSeconds -lt $request.timeout) {
        try {
            if (-not $calculated) {
                if ($request.kind -eq 'edb') { $sheet.Range('A1').Calculate() }
                else { $sheet.Calculate() }
                $calculated = $true
            }
            Start-Sleep -Seconds 2
            if (Test-WindResponse) {
                # Wind can finish spilling a series after Excel reports xlDone.
                $size = "$($sheet.UsedRange.Rows.Count),$($sheet.UsedRange.Columns.Count)"
                if ($size -eq $previousSize) {
                    $book.SaveAs($OutputFile, 51)
                    return
                }
                $previousSize = $size
            } else { $previousSize = -1 }
        } catch [Runtime.InteropServices.COMException] {
            if ($_.Exception.HResult -notin @(-2147418111, -2146777998, -2147417846)) { throw }
            Start-Sleep -Seconds 1
        }
    }
    throw "Timed out waiting for Wind $($request.kind). Check the login, codes and add-in."
} finally {
    try {
        $empty = $false
        try {
            if ($null -ne $book) {
                $book.Close($false)
                $empty = ($null -ne $privateProcess -and -not $excel.Visible -and $excel.Workbooks.Count -eq 0)
            }
        }
        finally {
            if ($null -ne $excel) {
                $excel.Quit()
                [void][Runtime.InteropServices.Marshal]::FinalReleaseComObject($excel)
                if ($empty) {
                    $sheet = $book = $null
                    [GC]::Collect()
                    [GC]::WaitForPendingFinalizers()
                    if (-not $privateProcess.WaitForExit(4500)) {
                        $privateProcess.Refresh()
                        if (-not $privateProcess.HasExited -and $privateProcess.MainWindowHandle -eq 0) {
                            $privateProcess.Kill()
                            [void]$privateProcess.WaitForExit(2500)
                        }
                    }
                }
            }
        }
    } finally {
        if ($locked) { $gate.ReleaseMutex() }
        $gate.Dispose()
    }
}
