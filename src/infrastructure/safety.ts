import { readFileSync } from 'node:fs';
import pino from 'pino';
import type { DestinationStream, Logger, ChildLoggerOptions, Bindings } from 'pino';
import { AppError, isRecord } from '../domain/model.js';

export const JWT_PATTERN = /eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g;
const knownSecrets = new Set<string>();
export function registerSecret(value: string): void { if (value) knownSecrets.add(value); }
export function redact(value: unknown, secrets: readonly string[] = []): unknown {
  const values = [...knownSecrets,...secrets]; const seen = new WeakSet<object>();
  function text(value: string): string {
    let result = value;
    for (const secret of values) if (secret) result = result.replaceAll(secret,'[REDACTED]');
    return result.replace(JWT_PATTERN,'[REDACTED]').replace(/\bBearer\s+\S+/gi,'Bearer [REDACTED]');
  }
  function visit(item: unknown, depth: number): unknown {
    if (typeof item === 'string') return text(item);
    if (item instanceof Error) return {code:item instanceof AppError ? text(item.code) : 'internal_error'};
    if (item instanceof Uint8Array) return '[BINARY]';
    if (item === null || typeof item !== 'object') return item;
    if (depth > 12) return '[TRUNCATED]';
    if (seen.has(item)) return '[CIRCULAR]'; seen.add(item);
    if (Array.isArray(item)) return item.map(v=>visit(v,depth+1));
    return Object.fromEntries(Object.entries(item).map(([key,v])=>[text(key),
      /authorization|token|password|secret|cookie/i.test(key) ? '[REDACTED]' : visit(v,depth+1)]));
  }
  return visit(value,0);
}
export function writeJson(value: unknown): void { process.stdout.write(JSON.stringify(redact(value))+'\n'); }
export function loadToken(path: string): string {
  let text: string;
  try { text = readFileSync(path,'utf8'); } catch { throw new AppError('credential_file_unreadable'); }
  const tokens = [...new Set(text.match(JWT_PATTERN) ?? [])];
  if (tokens.length !== 1 || tokens[0] === undefined) throw new AppError('credential_file_must_contain_one_token');
  registerSecret(tokens[0]); return tokens[0];
}
export function createLogger(options: { level?: string; secrets?: readonly string[]; destination?: DestinationStream } = {}) {
  options.secrets?.forEach(registerSecret);
  const safeLog=(value:object)=>{const safe=redact(value);return isRecord(safe)?safe:{event:'invalid_log'};};
  const logger=pino({level:options.level ?? 'info',
    hooks:{streamWrite(line) {
      // Final boundary also covers values produced by Pino serializers after logMethod.
      try {return JSON.stringify(redact(JSON.parse(line) as unknown))+'\n';}
      catch {return '{"level":50,"event":"log_redaction_failed"}\n';}
    },logMethod(args,method) {
      let safe: typeof args;
      try { safe = args.map(value=>redact(value)) as typeof args; }
      catch { safe = [{event:'log_redaction_failed'}]; }
      method.apply(this,safe);
    }},
    formatters:{bindings:safeLog,log:safeLog},
    serializers:{err:()=>({code:'internal_error'}),req:req=>({method:req.method}),res:res=>({statusCode:res.statusCode})}
  },options.destination);
  // Pino resets the bindings formatter on child creation unless explicitly supplied.
  const child=logger.child;
  logger.child=function<Child extends string=never>(this:Logger,bindings:Bindings,childOptions?:ChildLoggerOptions<Child>):Logger<Child> {
    const create=child<Child>;
    return create.call(this,safeLog(bindings),{...childOptions,formatters:{...childOptions?.formatters,bindings:safeLog,log:safeLog},
      ...(childOptions?.msgPrefix ? {msgPrefix:String(redact(childOptions.msgPrefix))} : {})});
  };
  return logger;
}
