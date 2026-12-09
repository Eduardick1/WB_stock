import Fastify, { LogController } from 'fastify';
import type { Logger } from 'pino';
import type { StateStore } from '../application/ports.js';
import { renderStatus } from './html.js';
import { isRecord } from '../domain/model.js';

export function createServer(state: StateStore, logger: Logger) {
  const app = Fastify({ loggerInstance: logger, logController: new LogController({ disableRequestLogging: true }), forceCloseConnections: true, connectionTimeout: 5000, requestTimeout: 20000 });
  app.get<{ Querystring: { page?: number } }>('/', { schema: { querystring: { type: 'object', properties: { page: { type: 'integer', minimum: 1, maximum: 100000 } }, additionalProperties: false } } }, async (request, reply) => {
    const page = request.query.page ?? 1; const runs = state.listRuns(20, (page - 1) * 20);
    const issues = runs[0] ? state.listIssues(runs[0].id, 100) : [];
    return reply.type('text/html; charset=utf-8').header('Content-Security-Policy', "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'").header('X-Content-Type-Options', 'nosniff').send(renderStatus(runs, issues, page, state.loadPublishedSource()));
  });
  app.get('/api/status', async () => ({ canWriteWb: false, publishedSource: state.loadPublishedSource(), runs: state.listRuns(50) }));
  app.get('/healthz', async () => ({ status: 'ok', storage: 'ready', canWriteWb: false }));
  app.setErrorHandler((error, _request, reply) => {
    const invalid = isRecord(error) && 'validation' in error; reply.code(invalid ? 400 : 500).send({ code: invalid ? 'invalid_request' : 'internal_error' });
  });
  return app;
}
