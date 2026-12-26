'use strict';

const archiver = require('archiver');
const encryptedZip = require('archiver-zip-encrypted');

if (!archiver.isRegisteredFormat('zip-encrypted')) {
  archiver.registerFormat('zip-encrypted', encryptedZip);
}

async function encryptedArchive(files, password) {
  if (typeof password !== 'string' || !password.trim()) throw new Error('Missing archive password');
  const archive = archiver.create('zip-encrypted', {
    zlib: { level: 9 },
    encryptionMethod: 'aes256',
    password
  });
  return new Promise((resolve, reject) => {
    const buffers = [];
    archive.on('data', data => buffers.push(data));
    archive.once('end', () => resolve(Buffer.concat(buffers)));
    archive.once('error', reject);
    for (const file of files) archive.append(file.content, { name: file.name });
    archive.finalize().catch(reject);
  });
}

module.exports = { encryptedArchive };
