'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { encryptedArchive } = require('../api/utils/encryptedArchive');

// Check configuration before an import writes any users to the database.
function credentialExportPassword(env = process.env) {
  const password = env.IMPORT_CREDENTIALS_PASSWORD;
  if (!password?.trim() || password === env.REPORT_ZIP_PASSWORD) {
    throw new Error('Set a separate IMPORT_CREDENTIALS_PASSWORD for this import.');
  }
  return password;
}

async function writeCredentialExport(csvPath, credentials, password) {
  const rows = credentials.filter(row => row.temporaryPassword);
  if (!rows.length) return;
  const { createObjectCsvStringifier } = require('csv-writer');
  const csv = createObjectCsvStringifier({
    header: [{ id: 'username', title: 'username' }, { id: 'temporaryPassword', title: 'password' }]
  });
  const content = Buffer.from(csv.getHeaderString() + csv.stringifyRecords(rows));
  const archive = await encryptedArchive([{ name: 'credentials.csv', content }], password);
  // A rerun must never overwrite the only copy of earlier passwords.
  const { dir, name } = path.parse(csvPath);
  const filename = path.join(dir, name + '-' + Date.now() + '.zip');
  fs.writeFileSync(filename, archive, { flag: 'wx', mode: 0o600 });
  return filename;
}

module.exports = { credentialExportPassword, writeCredentialExport };
