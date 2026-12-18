param([string]$Archive)
$ErrorActionPreference = 'Stop'
$dir = Join-Path $PSScriptRoot '../shared_data/dashboard'
New-Item -ItemType Directory -Force $dir | Out-Null
$name = 'TrendCast_Hala_ML_Final_hala-j1-20261126-r2.zip'
$target = Join-Path $dir $name
$hash = 'e653e3ace8c4bc040190873ea3078a41011691e584d64f1915f70177017bd609'
if (!(Test-Path -LiteralPath $target)) {
    $stage = Join-Path $dir ([guid]::NewGuid().ToString() + '.part')
    if ($Archive) { Copy-Item -LiteralPath $Archive -Destination $stage }
    else { Invoke-WebRequest -UseBasicParsing -Uri "https://github.com/Urgsalman/trendcast-big-data-platform/releases/download/hala-ml-j1-20261126-r2/$name" -OutFile $stage }
    if ((Get-FileHash -LiteralPath $stage).Hash -ne $hash) { throw 'Empreinte du paquet incorrecte.' }
    Move-Item -LiteralPath $stage -Destination $target
}
if ((Get-FileHash -LiteralPath $target).Hash -ne $hash) { throw 'Le paquet local ne correspond pas à la release.' }
Write-Output "Release vérifiée : $target"
