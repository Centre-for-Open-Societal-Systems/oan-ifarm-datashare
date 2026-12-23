param(
    [string]$Config = "config.local.yaml"
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Get-Content .\.env -ErrorAction Stop | ForEach-Object {
    if ($_ -match '^\s*#' -or $_ -notmatch '=') { return }
    if ($_ -match '^(IFARM_[A-Z0-9_]+)=(.*)$') {
        Set-Item -Path "Env:$($matches[1])" -Value $matches[2]
    }
}

$python = Join-Path $PSScriptRoot "ifarmvenv\Scripts\python.exe"
if (-not (Test-Path $python)) {
    throw "Missing $python - activate/create ifarmvenv first."
}

$watchRoots = @(
    (Join-Path $PSScriptRoot "data\events"),
    (Join-Path $PSScriptRoot "data\direct_applied"),
    (Join-Path $PSScriptRoot "data\approval_queue"),
    (Join-Path $PSScriptRoot "data\failed"),
    (Join-Path $PSScriptRoot "data\drafts"),
    (Join-Path $PSScriptRoot "data\review")
) | ForEach-Object {
    New-Item -ItemType Directory -Force -Path $_ | Out-Null
    $_
}

function Show-EventSummary([string]$path) {
    try {
        $j = Get-Content -Raw -Path $path | ConvertFrom-Json
        $share = if ($j.share_id) { $j.share_id } elseif ($j.PSObject.Properties.Name -contains "share_id") { $j.share_id } else { "?" }
        $moment = $j.moment
        $eid = $j.event_id
        $farmer = $null
        $rec = $j.record
        if ($rec -and $rec.crop_farmer_lookup) {
            $farmer = $rec.crop_farmer_lookup[0].farmer_id
        }
        $bucket = Split-Path (Split-Path $path -Parent) -Leaf
        $line = "[{0}] {1}  share={2} moment={3} event_id={4} farmer_id={5}" -f `
            (Get-Date -Format "HH:mm:ss"), $bucket, $share, $moment, $eid, $farmer
        if ($j.error_type) {
            $msg = $j.message
            $line = "[{0}] failed  share={1} event_id={2}  {3}: {4}" -f `
                (Get-Date -Format "HH:mm:ss"), $msg.share_id, $msg.event_id, $j.error_type, $j.error
            Write-Host $line -ForegroundColor Red
        } elseif ($j.review_reason) {
            Write-Host "$line  REVIEW: $($j.review_reason)  submission=$($j.submission_id)" -ForegroundColor Magenta
        } elseif ($j.draft_reason) {
            Write-Host "$line  DRAFT: $($j.draft_reason)  submission=$($j.submission_id)" -ForegroundColor Cyan
        } elseif ($j.hold_reason) {
            Write-Host "$line  HELD: $($j.hold_reason)" -ForegroundColor Yellow
        } else {
            Write-Host $line -ForegroundColor Green
        }
        Write-Host "         $path" -ForegroundColor DarkGray
    } catch {
        Write-Host "[$(Get-Date -Format 'HH:mm:ss')] NEW FILE  $path" -ForegroundColor Yellow
    }
}

$script:seen = [System.Collections.Generic.HashSet[string]]::new()
Get-ChildItem -Path $watchRoots -Recurse -Filter *.json -File -ErrorAction SilentlyContinue |
    ForEach-Object { [void]$script:seen.Add($_.FullName) }

$watchers = @()
$subscribers = @()
foreach ($root in $watchRoots) {
    $w = New-Object System.IO.FileSystemWatcher $root, "*.json"
    $w.IncludeSubdirectories = $true
    $w.EnableRaisingEvents = $true
    $watchers += $w
    foreach ($evt in @("Created", "Changed")) {
        $subscribers += Register-ObjectEvent -InputObject $w -EventName $evt -Action {
            $path = $Event.SourceEventArgs.FullPath
            if (-not $path.EndsWith(".json")) { return }
            Start-Sleep -Milliseconds 150
            if (-not (Test-Path $path)) { return }
            if ($script:seen.Contains($path)) { return }
            [void]$script:seen.Add($path)
            try { [Console]::Beep(880, 120) } catch {}
            Show-EventSummary $path
        }
    }
}

Clear-Host
Write-Host "=== iFarm datashare LIVE WATCH ===" -ForegroundColor Cyan
Write-Host "config : $Config"
Write-Host "mode   : REQUIRE_APPROVAL=$env:IFARM_REQUIRE_APPROVAL  token_set=$([bool]$env:IFARM_DIRECT_BEARER_TOKEN)"
Write-Host "watching:"
$watchRoots | ForEach-Object { Write-Host "  $_" }
Write-Host "already on disk: $($script:seen.Count) json file(s) (ignored until new)"
Write-Host "Ctrl+C to stop."
Write-Host "----------------------------------"
Write-Host ""

try {
    & $python -m ifarm_datashare --config $Config consume
} finally {
    $subscribers | ForEach-Object { Unregister-Event -SourceIdentifier $_.Name -ErrorAction SilentlyContinue }
    $watchers | ForEach-Object { $_.EnableRaisingEvents = $false; $_.Dispose() }
}
