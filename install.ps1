# Windows x64. Run in PowerShell as the user who will use BatonLoom.
& {
    $ErrorActionPreference = 'Stop'
    if ($env:OS -ne 'Windows_NT' -or ($env:PROCESSOR_ARCHITECTURE -ne 'AMD64' -and $env:PROCESSOR_ARCHITEW6432 -ne 'AMD64')) {
        throw 'BatonLoom provides a Windows x64 installer.'
    }
    $repo = 'BatonLoom/batonloom'
    $asset = 'batonloom-windows-x64.msi'
    $releases = Invoke-RestMethod "https://api.github.com/repos/$repo/releases?per_page=30"
    $release = $releases | Where-Object {
        !$_.draft -and $_.tag_name -cmatch '^v[0-9]+\.[0-9]+\.[0-9]+(-(alpha|beta|rc)\.[0-9]+)?$' -and
        $asset -in $_.assets.name -and 'SHA256SUMS' -in $_.assets.name
    } | Sort-Object published_at -Descending | Select-Object -First 1
    if (!$release) { throw 'No public installer yet. See https://github.com/BatonLoom/batonloom#installation' }
    $base = "https://github.com/$repo/releases/download/$($release.tag_name)"
    $dir = New-Item -ItemType Directory -Path (Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid().ToString()))
    $msi = Join-Path $dir $asset
    $sums = Join-Path $dir 'SHA256SUMS'
    try {
        Invoke-WebRequest "$base/SHA256SUMS" -UseBasicParsing -OutFile $sums
        $pattern = '^([a-fA-F0-9]{64})  ' + [regex]::Escape($asset) + '$'
        $hash = @(Get-Content $sums | ForEach-Object { if ($_ -match $pattern) { $Matches[1] } })
        if ($hash.Count -ne 1) { throw 'Missing or ambiguous installer checksum.' }
        Invoke-WebRequest "$base/$asset" -UseBasicParsing -OutFile $msi
        if ((Get-FileHash $msi -Algorithm SHA256).Hash -ne $hash[0]) { throw 'Installer checksum mismatch.' }
        $proc = Start-Process "$env:SystemRoot\System32\msiexec.exe" -ArgumentList ('/i "{0}" /passive /norestart' -f $msi) -Wait -PassThru
        if ($proc.ExitCode -notin 0,3010) { throw "Windows Installer failed ($($proc.ExitCode))." }
        Write-Host "Installed BatonLoom $($release.tag_name). Open a new terminal and run batonloom demo --team."
    } finally {
        foreach ($file in $msi,$sums,$dir.FullName) {
            if (Test-Path -LiteralPath $file) { Remove-Item -LiteralPath $file -Force }
        }
    }
}
