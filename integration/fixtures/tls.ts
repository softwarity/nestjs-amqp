import { readFileSync } from 'node:fs';
import * as path from 'node:path';

/**
 * The test PKI written by integration/tls/generate.sh (globalSetup runs it).
 * Read lazily: a spec that never opens a TLS connection should not need it.
 */
const dir = path.join(__dirname, '..', 'tls', 'generated');

export function testPki(): { ca: Buffer; cert: Buffer; key: Buffer; rogueCert: Buffer; rogueKey: Buffer } {
  const read = (file: string): Buffer => readFileSync(path.join(dir, file));
  return {
    ca: read('ca.crt'),
    cert: read('client.crt'),
    key: read('client.key'),
    rogueCert: read('rogue.crt'),
    rogueKey: read('rogue.key'),
  };
}
