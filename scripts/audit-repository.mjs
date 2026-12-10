// No credentials, matching text, credential digests or raw Git output leave this process.
import { readFileSync, readdirSync, lstatSync, existsSync, openSync, readSync, closeSync, writeFileSync } from 'node:fs';
import { resolve, join, relative, sep } from 'node:path';
import { spawnSync } from 'node:child_process';
import { parseArgs } from 'node:util';
const args=parseArgs({options:{root:{type:'string'},private:{type:'string'},out:{type:'string'},runtime:{type:'boolean'}}}).values;
const root=resolve(args.root??'.');
const privateFile=resolve(args.private??join(root,'.local/secrets/wb-token.md'));
const jwt=/eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g;
const known=existsSync(privateFile)?[...new Set(readFileSync(privateFile,'utf8').match(jwt)??[])]:[];
const signatures=[jwt,/-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----/g,/\b(?:ghp_|github_pat_|sk-proj-)[A-Za-z0-9_-]{20,}/g,/\bAKIA[A-Z0-9]{16}\b/g];
const report={status:'ok',scope:args.runtime?'public_and_local_runtime':'public_worktree',knownCredentialAvailable:known.length>0,files:0,bytes:0,objects:0,objectBytes:0,metadataFiles:0,allowedPrivateFiles:0,findings:0,readErrors:0,externalLinks:0,nonStandaloneGit:false};
function inspect(buffer){const text=buffer.toString('utf8');if(known.some(value=>text.includes(value))||signatures.some(pattern=>{pattern.lastIndex=0;return pattern.test(text);}))report.findings++;}
function file(path,metadata=false){
  if(path===privateFile||path.startsWith(join(root,'.local/secrets')+sep)){report.allowedPrivateFiles++;return;}
  try{const stat=lstatSync(path);if(stat.isSymbolicLink()){report.externalLinks++;return;}if(!stat.isFile())return;
    const fd=openSync(path,'r');const buffer=Buffer.alloc(1024*1024);let tail=Buffer.alloc(0);try{let n;while((n=readSync(fd,buffer,0,buffer.length,null))>0){inspect(Buffer.concat([tail,buffer.subarray(0,n)]));tail=Buffer.from(buffer.subarray(Math.max(0,n-16384),n));}}finally{closeSync(fd);}
    report.files++;report.bytes+=stat.size;if(metadata)report.metadataFiles++;
  }catch{report.readErrors++;}
}
function walk(path,metadata=false){for(const item of readdirSync(path,{withFileTypes:true})){const p=join(path,item.name);if(item.isSymbolicLink()){report.externalLinks++;continue;}if(item.isDirectory()){if(!metadata&&['node_modules','dist'].includes(item.name))continue;if(!metadata&&item.name==='.git')continue;if(!metadata&&item.name==='.local'&&!args.runtime)continue;walk(p,metadata);}else file(p,metadata);}}
try{
  walk(root);
  const git=join(root,'.git');report.nonStandaloneGit=!existsSync(git)||!lstatSync(git).isDirectory()||existsSync(join(git,'objects/info/alternates'))||existsSync(join(git,'commondir'))||existsSync(join(git,'shallow'));
  if(!report.nonStandaloneGit){walk(git,true);
    const result=spawnSync('git',['cat-file','--batch-all-objects','--batch'],{cwd:root,encoding:null,maxBuffer:256*1024*1024,windowsHide:true});
    if(result.status!==0||result.error)report.readErrors++;else{const data=result.stdout;let at=0;while(at<data.length){const end=data.indexOf(10,at);if(end<0)throw Error();const fields=data.subarray(at,end).toString('ascii').split(' ');const size=Number(fields[2]);if(!Number.isSafeInteger(size)||size<0||end+1+size>=data.length)throw Error();inspect(data.subarray(end+1,end+1+size));report.objects++;report.objectBytes+=size;at=end+size+2;}}
  }
}catch{report.readErrors++;}
report.status=report.findings||report.readErrors||report.externalLinks||report.nonStandaloneGit?'failed':'ok';
if(args.out)writeFileSync(resolve(args.out),JSON.stringify(report,null,2)+'\n');
console.log(JSON.stringify(report));process.exitCode=report.status==='ok'?0:1;
