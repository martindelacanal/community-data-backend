'use strict';

const { randomInt } = require('node:crypto');

// Staff sometimes read these aloud at check-in. Omit ambiguous characters.
const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789';
function temporaryPassword() {
  return Array.from({ length: 18 }, () => alphabet[randomInt(alphabet.length)]).join('');
}

module.exports = { temporaryPassword };
