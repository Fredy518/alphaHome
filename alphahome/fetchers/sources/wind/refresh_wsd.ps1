param([Parameter(Mandatory=$true)][string]$RequestFile,
      [Parameter(Mandatory=$true)][string]$OutputFile)
$ErrorActionPreference = 'Stop'
$jobs = @( (ConvertFrom-Json -InputObject (Get-Content -Raw -Encoding UTF8 -LiteralPath $RequestFile)) )
$excel = New-Object -ComObject Excel.Application
$excel.Visible = $false
$excel.DisplayAlerts = $false
$book = $null
try {
    $book = $excel.Workbooks.Add()
    $sheet = $book.Worksheets.Item(1)
    for ($i=0; $i -lt $jobs.Count; $i++) {
        $j = $jobs[$i]
        $sheet.Cells.Item(1,3*$i+1).Formula = ('=WSD("{0}","{1}","{2}","{3}","{4}")' -f $j.code,$j.field,$j.start,$j.end,$j.options)
    }
    $sheet.Calculate()
    for ($poll=0; $poll -lt 60; $poll++) {
        Start-Sleep -Seconds 2
        $done = $true
        for ($i=0; $i -lt $jobs.Count; $i++) {
            $val = $sheet.Cells.Item(1,3*$i+1).Value2
            if ( -not (($val -is [double] -and $val -gt 15000) -or
                      ($val -is [string] -and $val -match '^\d{4}[-/]\d{1,2}[-/]\d{1,2}$'))) { $done = $false }
        }
        if ($done -and $excel.CalculationState -eq 0) {
            $book.SaveAs($OutputFile,51)
            return
        }
    }
    throw 'Wind WSD returned no completed date series for a requested instrument.'
} finally {
    if ($null -ne $book) { $book.Close($false) }
    $excel.Quit()
    [void][Runtime.InteropServices.Marshal]::FinalReleaseComObject($excel)
}
