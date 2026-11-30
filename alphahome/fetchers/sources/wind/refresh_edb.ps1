param([Parameter(Mandatory=$true)][string]$WorkbookPath,
      [Parameter(Mandatory=$true)][string]$FirstCode)
$ErrorActionPreference = 'Stop'
$excel = New-Object -ComObject Excel.Application
$excel.Visible = $false
$excel.DisplayAlerts = $false
$book = $null
try {
    $book = $excel.Workbooks.Open($WorkbookPath, 0, $false)
    $sheet = $book.Worksheets.Item(1)
    $sheet.Range('A1').Calculate()
    for ($i = 0; $i -lt 45; $i++) {
        Start-Sleep -Seconds 2
        if ($sheet.Range('B6').Text -eq $FirstCode -and $sheet.UsedRange.Rows.Count -ge 10 -and $excel.CalculationState -eq 0) {
            $book.Save()
            return
        }
    }
    throw 'Wind EDB returned no completed observations. Check the Wind Excel session.'
} finally {
    if ($null -ne $book) { $book.Close($false) }
    $excel.Quit()
    [void][Runtime.InteropServices.Marshal]::FinalReleaseComObject($excel)
}
