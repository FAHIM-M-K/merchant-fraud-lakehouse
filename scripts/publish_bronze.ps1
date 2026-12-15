param(
    [Parameter(Mandatory = $true)]
    [string]$ReleasePath,
    [string]$Profile = 'merchant-fraud'
)

$ErrorActionPreference = 'Stop'

function Invoke-DatabricksFileCommand {
    param([string[]]$Arguments)
    & databricks fs @Arguments --profile $Profile
    if ($LASTEXITCODE -ne 0) {
        throw "Databricks file command failed: $($Arguments[0])"
    }
}

$release = (Resolve-Path -LiteralPath $ReleasePath).Path
$manifestFile = Join-Path $release 'manifest.json'
$manifest = Get-Content -LiteralPath $manifestFile -Raw | ConvertFrom-Json
if ($manifest.format_version -ne 1 -or
    $manifest.dataset_id -cnotmatch '^[a-z][a-z0-9_]{2,35}$' -or
    $manifest.release_id -cnotmatch '^\d{4}-\d{2}-\d{2}_\d{4}-\d{2}-\d{2}$') {
    throw 'Invalid release manifest.'
}

$files = @('payments.parquet', 'refunds.parquet', 'payouts.parquet', 'postgres_cdc.parquet')
if (@($manifest.files.PSObject.Properties).Count -ne $files.Count) {
    throw 'Unexpected payload file list.'
}
foreach ($name in $files) {
    $file = Join-Path $release "payload/$name"
    $expected = $manifest.files.$name
    if ($null -eq $expected -or
        (Get-Item -LiteralPath $file).Length -ne $expected.bytes -or
        (Get-FileHash -LiteralPath $file -Algorithm SHA256).Hash -ne $expected.sha256) {
        throw "Invalid release file: $name"
    }
}

$remote = "dbfs:/Volumes/payment_risk/fraud_bronze/landing/$($manifest.dataset_id)/$($manifest.release_id)"
Invoke-DatabricksFileCommand -Arguments @('mkdir', "$remote/payload")
$listing = @(Invoke-DatabricksFileCommand -Arguments @('ls', $remote, '--absolute'))
if ($listing | Where-Object { $_ -match '(?:^|/)manifest\.json\s*$' }) {
    $remoteCopy = New-TemporaryFile
    try {
        Invoke-DatabricksFileCommand -Arguments @('cp', "$remote/manifest.json", $remoteCopy.FullName, '--overwrite')
        if ((Get-FileHash -LiteralPath $remoteCopy.FullName).Hash -ne
            (Get-FileHash -LiteralPath $manifestFile).Hash) {
            throw "A different manifest already exists at $remote."
        }
        Write-Output "Already published: $remote"
        return
    } finally {
        Remove-Item -LiteralPath $remoteCopy.FullName -Force
    }
}

foreach ($name in $files) {
    Invoke-DatabricksFileCommand -Arguments @(
        'cp', (Join-Path $release "payload/$name"), "$remote/payload/$name", '--overwrite'
    )
}
Invoke-DatabricksFileCommand -Arguments @('cp', $manifestFile, "$remote/manifest.json")
Write-Output "Published: $remote"
