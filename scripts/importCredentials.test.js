'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { temporaryPassword } = require('../api/utils/temporaryPassword');
const { credentialExportPassword, writeCredentialExport } = require('./importCredentials');

test('credential exports require their own key before starting any import', () => {
  for (const value of [undefined, '', '  ', 'report-only']) {
    assert.throws(() => credentialExportPassword({
      IMPORT_CREDENTIALS_PASSWORD: value, REPORT_ZIP_PASSWORD: 'report-only'
    }), /IMPORT_CREDENTIALS_PASSWORD/);
  }
  assert.equal(credentialExportPassword({ IMPORT_CREDENTIALS_PASSWORD: 'fixture-only' }), 'fixture-only');
});

test('only new temporary credentials produce an encrypted ZIP, never a plain file', async t => {
  const writes = [];
  t.mock.method(fs, 'writeFileSync', (...args) => writes.push(args));
  const rows = [{ username: 'existing', matched: true }];
  assert.equal(await writeCredentialExport('fixture.csv', rows, null), undefined);
  assert.equal(writes.length, 0);
  rows.push({ username: 'new-person', temporaryPassword: temporaryPassword() });
  await assert.rejects(writeCredentialExport('fixture.csv', rows, ''), /archive password/);
  assert.equal(writes.length, 0);
  await writeCredentialExport('fixture.csv', rows, 'synthetic-import-key');
  assert.equal(writes.length, 1);
  const [filename, data, options] = writes[0];
  assert.match(filename, /^fixture-\d+\.zip$/);
  assert.equal(options.flag, 'wx');
  assert.equal(options.mode, 0o600);
  assert.equal(data.readUInt32LE(0), 0x04034b50);
  assert.equal(data.readUInt16LE(6) & 1, 1, 'ZIP encrypted entry flag');
  assert.equal(data.readUInt16LE(8), 99, 'WinZip AES');
  assert.equal(data.includes(Buffer.from(rows[1].temporaryPassword)), false);
});
