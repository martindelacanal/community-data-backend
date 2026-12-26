'use strict';

// Public resources with an explicit caching policy (e.g. home campaigns)
// override this default in the route before sending the response.
module.exports = function apiResponseHeaders(req, res, next) {
  res.set({
    'Cache-Control': 'private, no-store',
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'no-referrer'
  });
  next();
};
