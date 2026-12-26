'use strict';

const compression = require('compression');
const { constants } = require('node:zlib');

// Only public, non-personalized catalogs. Never compress credentials, user
// profiles, clinical data, reflected search results or file downloads.
const publicPaths = new Set([
  '/api/calendar/events', '/api/article/public', '/api/trusted-resources/filters',
  '/api/trusted-resources/public', '/api/trusted-resources/prices',
  '/api/trusted-resources/attributes', '/api/trusted-resources/services',
  '/api/trusted-resources/cities', '/api/home-cards/public', '/api/register/locations'
]);

const compress = compression({
  threshold: 1024,
  level: 4,
  brotli: { params: { [constants.BROTLI_PARAM_QUALITY]: 4 } },
  filter(req, res) {
    return res.statusCode === 200 && !res.hasHeader('Set-Cookie') && compression.filter(req, res);
  }
});

module.exports = function publicCompression(req, res, next) {
  if (req.method === 'GET' && publicPaths.has(req.path)) return compress(req, res, next);
  next();
};
