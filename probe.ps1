param([ValidateSet('evidence','target')][string]$Capture='evidence')
$ErrorActionPreference='Stop'
$run=[guid]::NewGuid().ToString('N')
$env:JAVA_TOOL_OPTIONS="-Dflow.probe=true -Dflow.testId=$run"
$id=[guid]::NewGuid().ToString()
foreach($round in 1,2){
 $start=Get-Date
 $log="evidence\$run-$round.log"
 $psi=New-Object System.Diagnostics.ProcessStartInfo
 $psi.FileName=$env:ComSpec
 $psi.Arguments="/d /c run.bat > $log 2>&1"
 $psi.WorkingDirectory=$pwd.Path
 $psi.UseShellExecute=$false
 $psi.CreateNoWindow=$true
 $proc=[Diagnostics.Process]::Start($psi)
 $signal=$null
 try {
  for($i=0;$i -lt 180;$i++){
   if($proc.HasExited){Get-Content $log -Tail 20; throw 'Launcher exited'}
   $signal=Get-ChildItem .runtime -Filter "probe-$run-*" | Where-Object {$_.LastWriteTime -gt $start -and $_.Name -match '^probe-[a-f0-9]+-\d+$' -and $_.Length} | Select-Object -First 1
   if($signal){break}
   Start-Sleep -Milliseconds 500
  }
  if(!$signal){throw 'Startup timeout'}
  $url="http://127.0.0.1:$(Get-Content $signal.FullName)"
  $head=@{'X-Lab'='local'}
  if($round -eq 1){
    foreach($fault in 'NONE','PAYMENT','DISPATCH'){
      $key=if($fault -eq 'DISPATCH'){$id}else{[guid]::NewGuid().ToString()}
      $null=Invoke-RestMethod "$url/api" -Method Post -Headers $head -ContentType application/json -Body (@{id=$key;units=3;fault=$fault}|ConvertTo-Json)
      Start-Sleep -Milliseconds 100
    }
  }
  for($i=0;$i -lt 90;$i++){
    $state=Invoke-RestMethod "$url/api"
    if(!$state.pending){break}
    Start-Sleep -Milliseconds 500
  }
  if($state.orders.Count -ne 3 -or $state.pending -or $state.orders[0].state -ne 'CANCELLED'){throw 'Projection mismatch'}
  $result=Invoke-RestMethod "$url/api/$id/replay" -Method Post -Headers $head
  if($result.applied -ne 7){throw 'Replay mismatch'}
  Write-Output "Round $round 3 orders, 7 compensation events replayed"
  if($round -eq 2){
   foreach($mode in 'light','dark'){
    $edge='C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe'
    $argsList="--headless --disable-gpu --disable-background-networking --no-first-run --user-data-dir=""$pwd\.runtime\$run-$mode"" --window-size=1400,950 --virtual-time-budget=3000 --screenshot=""$pwd\$Capture\$mode.png"" $url/#$mode"
    $browser=Start-Process -FilePath $edge -WindowStyle Hidden -ArgumentList $argsList -PassThru
    if(!$browser.WaitForExit(30000) -or !(Test-Path "$Capture/$mode.png")){throw 'Capture failed'}
   }
  }
 } finally {
  if($signal){New-Item -ItemType File ($signal.FullName+'.stop') | Out-Null}
  if(!$proc.WaitForExit(30000)){throw 'Shutdown timeout'}
  Write-Output "Launcher exit $($proc.ExitCode) in $(((Get-Date)-$start).TotalSeconds)s $log"
  if($proc.ExitCode -ne 0){throw 'Launcher failed'}
 }
}
