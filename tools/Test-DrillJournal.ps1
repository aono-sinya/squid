# Validate a finished drill offline. Reads no cluster credentials or node state.
param([Parameter(Mandatory)][string]$Path)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$run = $null
$sent = @{}
$pending = @{}
$confirmed = @{}
$recovered = @{}
$cases = @{}
$summary = $null
$inFlight = $null
$position = -1
$version = -1
$attempts = 0
$diagnostics = $false
$events = @{}
$quorumFailures = 0
$previous = @{}

# The fixed drill produces a small journal. Close it before validation can throw.
foreach ($line in [System.IO.File]::ReadAllLines((Resolve-Path -LiteralPath $Path).Path)) {
    $row = ConvertFrom-Json -InputObject $line
    if ($null -eq $run) {
        if ($row.kind -ne 'setup') { throw 'Missing setup record.' }
        $run = [guid]$row.run
    }
    if ($run -ne [guid]$row.run -or $null -ne $summary) { throw 'Unexpected run or trailing records.' }
    $data = $row.data
    switch ($row.kind) {
        'setup' {
            # Phase 14 journals predate the diagnostic payload.
            $diagnostics = ($null -ne $data.PSObject.Properties['diagnostics'] -and $data.diagnostics)
        }
        'operation' {
            if (-not $diagnostics) { continue }
            $diag = $data.diagnostics
            $slot = [string]$data.node
            if ($data.operation -in 'start','join') { $previous[$slot] = 0 }
            if ($data.result -eq 'no-quorum') {
                $previous[$slot]++
                $quorumFailures++
            }
            if ($diag.Lag -ne [Math]::Max([long]0, [long]($diag.Committed - $data.applied)) -or
                $diag.Missed -ne 0 -or $diag.NoQuorum -ne $previous[$slot] -or
                $diag.Unknown -ne 0 -or $diag.Rejected -ne 0 -or $diag.Timeouts -ne 0) {
                throw 'Unexpected local diagnostic counters or event gap.'
            }
            if ($data.operation -eq 'stop' -and ($diag.Role -ne 'Stopped' -or $diag.Events -notcontains 'stopped')) {
                throw 'Missing shutdown event.'
            }
            foreach ($event in $diag.Events) {
                if ($event -in 'added','removed' -and $data.scenario -ne 'replace-without-quorum') {
                    throw 'Membership event outside replacement.'
                }
                $events[$event] = $true
            }
        }
        'send' {
            if ($null -ne $inFlight) { throw 'Missing response record.' }
            $id = [string]$data.request
            $inFlight = $id
            $attempts++
            if (-not $sent.ContainsKey($id)) {
                if ($data.sequence -ne ($sent.Count + 1)) { throw 'Nonconsecutive request sequence.' }
                $sent[$id] = $data
            }
            if ($data.input -notmatch '^[A-Fa-f0-9]{64}$' -or $sent[$id].input -cne $data.input -or
                $sent[$id].sequence -ne $data.sequence) { throw 'Request identity changed on retry.' }
            $pending[$id] = $true
        }
        'reply' {
            $id = [string]$data.request
            if ($id -ne $inFlight -or $data.sequence -ne $sent[$id].sequence) { throw 'Unmatched response.' }
            $inFlight = $null
            if ($data.result -eq 'ok') {
                $pending.Remove($id)
                $confirmed[$id] = $true
            }
        }
        'reconciled' {
            $id = [string]$data.request
            if ($data.result -ne 'missing' -or -not $pending.ContainsKey($id) -or $confirmed.ContainsKey($id)) {
                throw 'Invalid request reconciliation.'
            }
            $pending.Remove($id)
        }
        'snapshot' {
            if (-not $data.balanced -or $data.lost -ne 0 -or $data.duplicates -ne 0 -or
                $data.minoritySuccesses -ne 0 -or $data.unresolved -ne $pending.Count -or
                $data.position -lt $position -or $data.version -lt $version) { throw 'Snapshot verification failed.' }
            $position = $data.position
            $version = $data.version
        }
        'recovered' { $recovered[$data.fault] = $data.durationMs }
        'verified' { $cases[$data.scenario] = $true }
        'summary' { $summary = $data }
    }
}
if ($null -eq $summary -or -not $summary.passed -or -not $summary.cleanup -or
    $null -ne $inFlight -or $pending.Count -ne 0 -or $summary.unresolved -ne 0 -or
    $summary.minoritySuccesses -ne 0 -or $summary.confirmed -ne $confirmed.Count -or
    $confirmed.Count -ne 5 -or $sent.Count -ne 6 -or $attempts -ne 8 -or $version -le 0) {
    throw "Incomplete or failed drill. Unresolved requests: $($pending.Count)"
}
foreach ($name in 'lost-reply','partition','renew','replace-without-quorum','restart-and-retired-peer') {
    if (-not $cases.ContainsKey($name)) { throw "Missing scenario $name" }
}
foreach ($name in 'drop-response-and-stop-leader','isolate-leader','retired-certificate','lose-four-voter-majority','restart-all') {
    if (-not $recovered.ContainsKey($name)) { throw "Missing recovery $name" }
}
if ($diagnostics) {
    foreach ($event in 'role:Leader','role:Follower','added','removed','stopped') {
        if (-not $events.ContainsKey($event)) { throw "Missing diagnostic event $event" }
    }
}
[pscustomobject]@{
    Run = $run
    Attempts = $attempts
    Confirmed = $confirmed.Count
    Unresolved = $pending.Count
    RecoveryMs = $recovered
    DiagnosticsChecked = $diagnostics
    QuorumFailures = $quorumFailures
}
