param(
    [switch]$SkipBuild
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

if (-not $SkipBuild) {
    Write-Host "Building kafka-client (release)..." -ForegroundColor Cyan
    $env:CARGO_BUILD_JOBS = if ($env:CARGO_BUILD_JOBS) { $env:CARGO_BUILD_JOBS } else { "4" }
    cargo build --release --bin kafka-client
    if ($LASTEXITCODE -ne 0) {
        throw "cargo build failed with exit code $LASTEXITCODE"
    }
}

$dist = Join-Path $root "release-dist"
New-Item -ItemType Directory -Force -Path $dist | Out-Null
Copy-Item (Join-Path $root "target\release\kafka-client.exe") $dist -Force

$opensslBin = $null
if ($env:OPENSSL_DIR -and (Test-Path (Join-Path $env:OPENSSL_DIR "bin"))) {
    $opensslBin = Join-Path $env:OPENSSL_DIR "bin"
} else {
    $localBin = Join-Path $root ".deps\openssl\Library\bin"
    if (Test-Path $localBin) { $opensslBin = $localBin }
}

foreach ($dll in @("libssl-3-x64.dll", "libcrypto-3-x64.dll")) {
    $src = if ($opensslBin) { Join-Path $opensslBin $dll } else { $null }
    if (-not $src -or -not (Test-Path $src)) {
        $candidates = Get-ChildItem -Path (Join-Path $root "target\release") -Filter $dll -ErrorAction SilentlyContinue
        if ($candidates) { $src = $candidates[0].FullName }
    }
    if ($src -and (Test-Path $src)) {
        Copy-Item $src $dist -Force
        Write-Host "Bundled $dll" -ForegroundColor Green
    } else {
        Write-Warning "Could not find $dll; ensure OpenSSL runtime DLLs sit next to kafka-client.exe"
    }
}

# Bundle Microsoft Visual C++ runtime DLL (app-local redistributable from Visual Studio Redist)
$vswhere = Join-Path ${env:ProgramFiles(x86)} "Microsoft Visual Studio\Installer\vswhere.exe"
$vcDll = $null
if (Test-Path $vswhere) {
    $vsInstall = & $vswhere -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath
    if ($vsInstall) {
        $redistDir = Join-Path $vsInstall "VC\Redist\MSVC"
        if (Test-Path $redistDir) {
            $cand = Get-ChildItem -Path $redistDir -Recurse -Filter "vcruntime140.dll" -ErrorAction SilentlyContinue |
                Where-Object { $_.FullName -notlike '*onecore*' -and $_.FullName -like '*x64*Microsoft.VC*' } |
                Sort-Object FullName -Descending | Select-Object -First 1
            if ($cand) { $vcDll = $cand.FullName }
        }
    }
}
if (-not $vcDll -and (Test-Path "C:\Windows\System32\vcruntime140.dll")) {
    $vcDll = "C:\Windows\System32\vcruntime140.dll"
}
if ($vcDll -and (Test-Path $vcDll)) {
    Copy-Item $vcDll $dist -Force
    foreach ($extraDir in @("target\debug\", "target\release\")) {
        try {
            Copy-Item $vcDll (Join-Path $root $extraDir) -Force -ErrorAction Stop
        } catch {
            Write-Host "Skipped $extraDir runtime copy (file in use by a running process)" -ForegroundColor Yellow
        }
    }
    Write-Host "Bundled vcruntime140.dll" -ForegroundColor Green
} else {
    Write-Warning "Could not locate vcruntime140.dll to bundle."
}

# Copy open-source license texts and notices alongside binaries (MIT/BSD/Apache/OFL compliance)
$licDir = Join-Path $dist "third_party_licenses"
if (Test-Path $licDir) { Remove-Item $licDir -Recurse -Force }
Copy-Item (Join-Path $root "third_party_licenses") $licDir -Recurse -Force
foreach ($doc in @("THIRD_PARTY_NOTICES.md", "LICENSE")) {
    $srcDoc = Join-Path $root $doc
    if (Test-Path $srcDoc) { Copy-Item $srcDoc $dist -Force }
}
Write-Host "Bundled third_party_licenses, THIRD_PARTY_NOTICES.md and LICENSE." -ForegroundColor Green

Write-Host "Done. Portable package is in: $dist" -ForegroundColor Green
Write-Host "Distribute the whole release-dist folder together (keeps license notices and OpenSSL DLLs intact)." -ForegroundColor Green
