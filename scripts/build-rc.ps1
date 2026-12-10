param([Parameter(Mandatory=$true)][string]$Destination)
$ErrorActionPreference='Stop'
$repoRoot=(Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$rcSha=(& git -C $repoRoot rev-parse HEAD).Trim()
if($LASTEXITCODE -ne 0 -or $rcSha -notmatch '^[0-9a-f]{40}$'){throw 'invalid_head'}
$dirty=& git -C $repoRoot status --porcelain
if($LASTEXITCODE -ne 0 -or $dirty){throw 'commit_public_changes_before_packaging'}
$rcDestination=[IO.Path]::GetFullPath($Destination)
if(Test-Path -LiteralPath $rcDestination){throw 'destination_must_be_new'}
New-Item -ItemType Directory -Path $rcDestination | Out-Null
$candidateRoot=Join-Path $rcDestination 'wb-stock-sync'
New-Item -ItemType Directory -Path $candidateRoot | Out-Null
$candidateGit=Join-Path $candidateRoot '.git'
& git clone --quiet --mirror --no-local --no-hardlinks $repoRoot $candidateGit
if($LASTEXITCODE -ne 0){throw 'clone_failed'}
& git --git-dir $candidateGit config core.bare false
if($LASTEXITCODE -ne 0){throw 'worktree_configuration_failed'}
& git -C $candidateRoot config --remove-section remote.origin
if($LASTEXITCODE -ne 0){throw 'remote_cleanup_failed'}
& git -C $candidateRoot reset --hard --quiet $rcSha
if($LASTEXITCODE -ne 0){throw 'checkout_failed'}
$sourceRefs=@(& git -C $repoRoot for-each-ref --format='%(refname) %(objectname)')
$candidateRefs=@(& git -C $candidateRoot for-each-ref --format='%(refname) %(objectname)')
if(Compare-Object $sourceRefs $candidateRefs){throw 'git_refs_mismatch'}
$sourceHistory=@(& git -C $repoRoot rev-list --all | Sort-Object)
$candidateHistory=@(& git -C $candidateRoot rev-list --all | Sort-Object)
if(Compare-Object $sourceHistory $candidateHistory){throw 'git_history_mismatch'}
& git -C $candidateRoot fsck --full --no-reflogs *> (Join-Path $rcDestination 'git-fsck.txt')
if($LASTEXITCODE -ne 0){throw 'git_fsck_failed'}
$actual=(& git -C $candidateRoot rev-parse HEAD).Trim()
if($actual -ne $rcSha){throw 'head_mismatch'}
$rcManifest=Get-Content -LiteralPath (Join-Path $candidateRoot 'docs/source/manifest.json') -Raw -Encoding UTF8 | ConvertFrom-Json
foreach($rcSource in $rcManifest.files){
  $rcSourceHash=(Get-FileHash -LiteralPath (Join-Path $candidateRoot $rcSource.path) -Algorithm SHA256).Hash.ToLowerInvariant()
  if($rcSourceHash -ne $rcSource.sha256){throw 'canonical_archive_bytes_mismatch'}
}
& node (Join-Path $candidateRoot 'scripts/audit-repository.mjs') --root $candidateRoot --private (Join-Path $repoRoot '.local/secrets/wb-token.md') --out (Join-Path $rcDestination 'audit-before-zip.json')
if($LASTEXITCODE -ne 0){throw 'repository_audit_failed'}
$rcZip=Join-Path $rcDestination ('wb-stock-sync-'+$rcSha+'.zip')
Add-Type -AssemblyName System.IO.Compression.FileSystem
[IO.Compression.ZipFile]::CreateFromDirectory($candidateRoot,$rcZip,[IO.Compression.CompressionLevel]::Optimal,$true)
$rcBytes=(Get-Item -LiteralPath $rcZip).Length
if($rcBytes -gt 20000000){throw 'zip_over_20mb'}
[ordered]@{RC_SHA=$rcSha;RC_ZIP=$rcZip;bytes=$rcBytes}|ConvertTo-Json
