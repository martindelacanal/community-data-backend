'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { databaseTransport } = require('./databaseTransport');

test('RDS requires an authenticated TLS session independently of local development settings', () => {
  const env = { DB_SERVER_PUBLIC_KEY_FILE: 'missing-local-key', DB_SSL_CA_FILE: 'missing-local-ca' };
  for (const host of ['test.us-west-1.rds.amazonaws.com', 'test.CN-NORTH-1.rds.amazonaws.com.cn']) {
    const { ssl } = databaseTransport(host, env);
    assert.equal(ssl.minVersion, 'TLSv1.2');
    assert.equal(ssl.rejectUnauthorized, true);
    assert.equal(ssl.verifyIdentity, true);
    assert.ok(ssl.ca.length > 0);
  }
});

test('only loopback may use a pinned local MySQL key and missing files fail closed', () => {
  const local = { DB_SERVER_PUBLIC_KEY_FILE: __filename };
  assert.ok(Buffer.isBuffer(databaseTransport('localhost', local).serverPublicKey));
  assert.deepEqual(databaseTransport('example.invalid', local), {});
  assert.deepEqual(databaseTransport('example.rds.amazonaws.com.invalid', {}), {});
  assert.throws(() => databaseTransport('127.0.0.1', { DB_SERVER_PUBLIC_KEY_FILE: 'no-such-key.pem' }), { code: 'ENOENT' });
  assert.throws(() => databaseTransport('db.example.invalid', { DB_SSL_CA_FILE: 'no-such-ca.pem' }), { code: 'ENOENT' });
});
