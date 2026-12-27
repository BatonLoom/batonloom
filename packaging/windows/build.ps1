param(
    [Parameter(Mandatory)][ValidateRange(1,65535)][int]$Build,
    [string]$Binary = 'target\release\batonloom.exe',
    [string]$WixDir
)
$ErrorActionPreference = 'Stop'
Set-Location "$PSScriptRoot\..\.."
$stage = New-Item -ItemType Directory -Force 'target\installer'
if (!$WixDir) {
    $WixDir = Join-Path $stage 'wix'
    $archive = Join-Path $stage 'wix.zip'
    Invoke-WebRequest 'https://github.com/wixtoolset/wix3/releases/download/wix3141rtm/wix314-binaries.zip' -OutFile $archive
    if ((Get-FileHash $archive -Algorithm SHA256).Hash -ne '6AC824E1642D6F7277D0ED7EA09411A508F6116BA6FAE0AA5F2C7DAA2FF43D31') {
        throw 'WiX archive checksum mismatch'
    }
    Expand-Archive $archive -DestinationPath $WixDir -Force
}
$manifest = Get-Content Cargo.toml -Raw
if ($manifest -notmatch '(?m)^version = "(\d+\.\d+)\.') { throw 'Missing package version' }
$version = "$($Matches[1]).$Build"
$obj = Join-Path $stage 'batonloom.wixobj'
$out = New-Item -ItemType Directory -Force 'target\packages'
$msi = Join-Path $out 'batonloom-windows-x64.msi'
& "$WixDir\candle.exe" -nologo -wx "-dVersion=$version" "-dBinary=$Binary" -out $obj "$PSScriptRoot\batonloom.wxs"
if ($LASTEXITCODE) { throw 'WiX compilation failed' }
# ICE91 concerns machine-wide installs. This package is deliberately user-only.
& "$WixDir\light.exe" -nologo -wx -sice:ICE91 -spdb -out $msi $obj
if ($LASTEXITCODE) { throw 'MSI linking failed' }
