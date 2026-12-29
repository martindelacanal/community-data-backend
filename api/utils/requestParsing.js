'use strict';

const bodyParser = require('body-parser');

module.exports = function configureRequestParsing(app) {
  // Preserve Express 4 query semantics so bracketed fields reach the
  // validators as arrays/objects instead of being ignored as unknown keys.
  app.set('query parser', 'extended');
  app.use(bodyParser.urlencoded({ extended: false }));
  // Only the CSV preflight is allowed a larger JSON payload.
  app.use('/api/article/bulk/validate', bodyParser.json({ limit: '5mb' }));
  app.use(bodyParser.json());
  app.use((req, _res, next) => {
    // Existing routes read fields on an empty object for bodyless requests.
    if (req.body === undefined) req.body = {};
    next();
  });
};
