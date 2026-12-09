import { existsSync, statSync } from 'node:fs';
import { dirname } from 'node:path';
import { execFileSync } from 'node:child_process';

export function checkPrivateAccess(path: string): { ok: boolean; mode: string } {
  if (!existsSync(path)) return { ok: true, mode: 'not_configured' };
  const targets = [dirname(path), path];
  if (process.platform !== 'win32') return { ok: targets.every((p, i) => { const stat = statSync(p); return stat.uid === process.getuid?.() && (stat.mode & 0o777) === (i === 0 ? 0o700 : 0o600); }), mode: 'posix_permissions' };
  const script = `$ErrorActionPreference='Stop'; $me=[Security.Principal.WindowsIdentity]::GetCurrent().User.Value; $trusted=@($me,'S-1-5-18'); foreach($path in ($env:WB_ACL_TARGETS | ConvertFrom-Json)) { $acl=Get-Acl -LiteralPath $path; if(-not $acl.AreAccessRulesProtected -or $acl.GetOwner([Security.Principal.SecurityIdentifier]).Value -ne $me) {exit 1}; $rules=$acl.GetAccessRules($true,$true,[Security.Principal.SecurityIdentifier]); foreach($r in $rules) {if($r.IdentityReference.Value -notin $trusted -or $r.AccessControlType -ne 'Allow') {exit 1}}; foreach($sid in $trusted) {if(@($rules | Where-Object {$_.IdentityReference.Value -eq $sid -and $_.FileSystemRights -eq 'FullControl'}).Count -ne 1) {exit 1}} }; exit 0`;
  try { execFileSync('powershell', ['-NoProfile', '-NonInteractive', '-Command', script], { env: { ...process.env, WB_ACL_TARGETS: JSON.stringify(targets) }, stdio: 'pipe', windowsHide: true, timeout: 20000 }); return { ok: true, mode: 'ntfs_current_user_and_system' }; }
  catch { return { ok: false, mode: 'ntfs_current_user_and_system' }; }
}
