param(
    [string]$ReplayId = ('demo-' + (Get-Date -Format 'yyyyMMdd-HHmmss')),
    [ValidateSet('normal','robustness','both')][string]$Scenario = 'both',
    [switch]$SkipValidation
)
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
$compose = @('compose','-f','docker-compose.yml','-f','streaming/compose.yml')
function Invoke-Checked {
    param([string]$Program, [string[]]$Arguments)
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Program failed: $LASTEXITCODE" }
}
function Invoke-SparkCheck {
    param([string]$Job, [string[]]$EnvironmentArgs = @())
    Invoke-Checked docker ($compose + @('run','--rm','--no-deps','--use-aliases') + $EnvironmentArgs + @('replay-consumer','--master','spark://spark-master:7077','--conf','spark.driver.host=replay-consumer','--conf','spark.cores.max=2','--conf','spark.sql.shuffle.partitions=4',"/opt/trendcast/streaming/$Job"))
}
Invoke-Checked '.\.venv\Scripts\python.exe' @('-m','streaming.prepare_observations')
Invoke-Checked docker ($compose + @('up','-d','--build','kafka','namenode','datanode-1','datanode-2','hdfs-init','spark-master','spark-worker-1','spark-worker-2'))
$masterReady = $false
for ($attempt=0; $attempt -lt 30; $attempt++) {
    try { $masterReady = (Invoke-RestMethod http://127.0.0.1:18080/json/).aliveworkers -eq 2 } catch { $masterReady = $false }
    if ($masterReady) { break }
    Start-Sleep -Seconds 2
}
if (-not $masterReady) { throw 'Les deux Workers Spark ne sont pas disponibles.' }
$archive='shared_data/dashboard/TrendCast_Hala_ML_Final_hala-j1-20261126-r2.zip'
Set-Content -LiteralPath "$archive.sha256" -Value 'e653e3ace8c4bc040190873ea3078a41011691e584d64f1915f70177017bd609' -Encoding ASCII
& .\analytics\ml\install_final_model.ps1 -ArchivePath $archive
Invoke-Checked docker ($compose + @('exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','kafka:29092','--create','--if-not-exists','--topic','trendcast.events.replay','--partitions','1','--replication-factor','1'))
$inputPath='/trendcast/replay/inputs/6583ca6c853b9b10/observations.csv'
& docker @compose exec -T namenode hdfs dfs -test -e $inputPath
if ($LASTEXITCODE -ne 0) {
    Invoke-Checked docker ($compose + @('cp','shared_data/replay/observations.csv','namenode:/tmp/trendcast-replay-observations.csv'))
    Invoke-Checked docker ($compose + @('exec','-T','namenode','hdfs','dfs','-mkdir','-p','/trendcast/replay/inputs/6583ca6c853b9b10'))
    Invoke-Checked docker ($compose + @('exec','-T','namenode','hdfs','dfs','-put','/tmp/trendcast-replay-observations.csv',$inputPath))
}
Invoke-Checked docker ($compose + @('stop','replay-consumer'))
Invoke-SparkCheck 'batch_export.py' @('-e','TRENDCAST_OBSERVATIONS_CSV=/replay/observations.csv','-e',"TRENDCAST_OBSERVATIONS_HDFS=hdfs://namenode:9000$inputPath")
Invoke-Checked docker ($compose + @('up','-d','replay-consumer'))
Invoke-Checked '.\.venv\Scripts\python.exe' @('-m','streaming.wait_ready')
$digest = (Get-FileHash shared_data/replay/observations.csv -Algorithm SHA256).Hash
$cases = if ($Scenario -eq 'both') { @('normal','robustness') } else { @($Scenario) }
foreach ($case in $cases) {
    $session = "$ReplayId-$case"
    Invoke-Checked '.\.venv\Scripts\python.exe' @('-m','ingestion.replay_producer','--csv','shared_data/replay/observations.csv','--sha256',$digest,'--manifest','shared_data/replay/manifest.json','--start-date','2026-11-18','--end-date','2026-11-20','--replay-id',$session,'--scenario',$case,'--delay','5')
    Invoke-Checked '.\.venv\Scripts\python.exe' @('-m','streaming.wait_ready','--session',$session)
}
if (-not $SkipValidation) {
    Invoke-Checked docker ($compose + @('stop','replay-consumer'))
    try { Invoke-SparkCheck 'verify_parity.py' } finally {
        Invoke-Checked docker ($compose + @('start','replay-consumer'))
    }
}
Write-Host 'Ouvrir http://localhost:8502 puis Streaming Replay. Le dashboard doit être démarré avec dashboard/compose.yml.'
Write-Host 'Reprise : docker compose -f docker-compose.yml -f streaming/compose.yml stop replay-consumer'
Write-Host '         docker compose -f docker-compose.yml -f streaming/compose.yml start replay-consumer'
Write-Host 'Conserver les checkpoints et la base. -SkipValidation raccourcit la présentation après une recette complète préalable.'
