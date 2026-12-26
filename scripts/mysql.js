'use strict';

const mysql = require('mysql2/promise');
const { databaseTransport } = require('../api/connection/databaseTransport');

function connectionOptions(options) {
  return { ...options, ...databaseTransport(options.host) };
}

module.exports = {
  createConnection: options => mysql.createConnection(connectionOptions(options)),
  createPool: options => mysql.createPool(connectionOptions(options))
};
