# Validate complete rounds before taking per-case medians. Never pool latency samples.
param(
    [Parameter(Mandatory)][string]$Path,
    [ValidateRange(1, 2147483647)][int]$Rounds = 3
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$rows = @(Import-Csv -LiteralPath $Path)
$profiles = 'base','serial','parallel','wide','no-index','three-index','mixed','large','hot','history'
$modes = 'local','guid3','session3','guid5','session5'
if ($rows.Count -ne $Rounds * $profiles.Count * $modes.Count) {
    throw "Expected $Rounds complete rounds of the capacity matrix. Found $($rows.Count) rows."
}

$cases = @{}
foreach ($row in $rows) {
    $key = "$($row.profile)/$($row.mode)"
    $round = [int]$row.round
    if ($row.profile -cnotin $profiles -or $row.mode -cnotin $modes -or $round -lt 1 -or $round -gt $Rounds) {
        throw "Unexpected case $key in round $round."
    }
    if (-not $cases.ContainsKey($key)) { $cases[$key] = @{} }
    if ($cases[$key].ContainsKey($round)) { throw "Duplicate case $key in round $round." }
    $cases[$key][$round] = $row
    if ([long]$row.heap_before -le 0 -or [long]$row.heap_after -le 0 -or [long]$row.peak_ws -le 0 -or
        [double]$row.ops_s -le 0 -or [double]$row.restart_ms -le 0 -or $row.writes -ne $row.callback_count) {
        throw "Invalid measurement for $key in round $round."
    }
}

function Get-CapacityMedian($Samples, $Column) {
    $values = @($Samples | ForEach-Object {
        if ($_.$Column -ne '') { [double]::Parse($_.$Column, [Globalization.CultureInfo]::InvariantCulture) }
    } | Sort-Object)
    if ($values.Count -eq 0) { return $null }
    if ($values.Count -ne $Rounds) { throw "Inconsistent sample count for $Column." }
    $mid = $values.Count -shr 1
    if ($values.Count % 2 -eq 1) { return $values[$mid] }
    return ($values[$mid - 1] + $values[$mid]) / 2
}

foreach ($profile in $profiles) {
    foreach ($mode in $modes) {
        $samples = $cases["$profile/$mode"].Values
        $result = [ordered]@{ profile = $profile; mode = $mode }
        foreach ($column in 'rows','row_bytes','indexes','workers','operations','writes','acks','receipts','reply_bytes') {
            $unique = @($samples | ForEach-Object { $_.$column } | Sort-Object -Unique)
            if ($unique.Count -ne 1) { throw "Inconsistent $column for $profile/$mode." }
            $result[$column] = $unique[0]
        }
        foreach ($column in $rows[0].PSObject.Properties.Name) {
            if ($column -ne 'round' -and -not $result.Contains($column)) {
                $result[$column] = Get-CapacityMedian $samples $column
            }
        }
        [pscustomobject]$result
    }
}
