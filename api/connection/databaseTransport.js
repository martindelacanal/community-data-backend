'use strict';

const { readFileSync } = require('node:fs');

// Keep RDS verification identical for the web pool and command-line jobs.
// An unverified key fetched on the first connection is never trusted.
function databaseTransport(host, env = process.env) {
  const hostname = String(host || 'localhost').trim().toLowerCase();
  const rds = /\.rds\.amazonaws\.com(?:\.cn)?\.?$/.test(hostname);
  if (rds || env.DB_SSL_CA_FILE) {
    const ca = rds ? require('aws-ssl-profiles').ca : readFileSync(env.DB_SSL_CA_FILE);
    return { ssl: { ca, verifyIdentity: true, rejectUnauthorized: true, minVersion: 'TLSv1.2' } };
  }
  if (['localhost', '127.0.0.1', '::1'].includes(hostname) && env.DB_SERVER_PUBLIC_KEY_FILE) {
    return { serverPublicKey: readFileSync(env.DB_SERVER_PUBLIC_KEY_FILE) };
  }
  return {};
}

module.exports = { databaseTransport };
