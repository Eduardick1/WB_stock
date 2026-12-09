import { cp, mkdir } from 'node:fs/promises';
const destination = new URL('../dist/src/infrastructure/sqlite/migrations/', import.meta.url);
await mkdir(destination, { recursive: true });
await cp(new URL('../src/infrastructure/sqlite/migrations/', import.meta.url), destination, { recursive: true });
