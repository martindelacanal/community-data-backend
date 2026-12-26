'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');
const moment = require('moment-timezone');
const hours = require('../services/resourceHours');

// Exercise real route code with no live DB, authentication, AWS or email imports.
const source = fs.readFileSync(path.join(__dirname, 'user.js'), 'utf8').replace(/\r\n/g, '\n');
function handler(route, overrides) {
  const start = source.indexOf(`router.get('${route}',`);
  assert.ok(start > 0);
  let run;
  vm.runInNewContext(source.slice(start, source.indexOf('\n});', start) + 4), {
    router: { get: (_, fn) => { run = fn; } },
    moment, ...hours, getCalendarToday: () => '2026-12-26', mapCalendarEventRow: row => row,
    console: { log() {}, error() {} }, logger: { error() {} }, ...overrides
  });
  return async query => {
    const res = { code: 200, status(code) { this.code = code; return this; }, json(body) { this.body = body; } };
    await run({ query }, res);
    return res;
  };
}

test('public calendar uses indexed DATE ranges including leap years and preserves the page contract', async () => {
  const calls = [];
  const calendar = handler('/calendar/events', {
    mysqlConnection: { promise: () => ({ query: async (sql, params) => {
      calls.push({ sql, params: [...params] });
      if (sql.includes('COUNT')) return [[{ total: 5 }]];
      return [[{ id: 1 }]];
    } }) }
  });
  const response = await calendar({ month: '2', year: '2024', page: '2', pageSize: '3' });
  assert.equal(response.code, 200);
  assert.equal(response.body.totalPages, 2);
  assert.deepEqual(calls[1].params, ['2024-02-01', '2024-02-29', 3, 3]);
  assert.match(calls[0].sql, /ce.date BETWEEN/);
  assert.doesNotMatch(calls[1].sql, /(?:YEAR|MONTH|DATE)\(ce.date\)/);
  await calendar({ year: '2026' });
  assert.deepEqual(calls[2].params, ['2026-01-01', '2026-12-31']);
  await calendar({ date: '2026-05-01' });
  assert.match(calls[3].sql, /ce.date = \?/);
});

test('malformed public filters are rejected before touching MySQL', async () => {
  const calendar = handler('/calendar/events');
  for (const query of [{ daysLimit: '-2' }, { month: 'not-a-number', year: '2026' },
    { date: '2026-02-29' }, { page: '1oops', pageSize: '5' }, { location_id: ['1', '2'] }]) {
    assert.equal((await calendar(query)).code, 400);
  }
  assert.equal((await handler('/article/public')({ limit: '-1' })).code, 400);
  assert.equal((await handler('/trusted-resources/public')({ pageSize: '1001' })).code, 400);
});

test('map cards skip unused catalogs, keep all filtering, return the total even past the last page', async () => {
  const calls = [];
  const map = handler('/trusted-resources/public', {
    mysqlConnection: { promise: () => ({ query: async (sql, params) => {
      calls.push({ sql, params: [...params] });
      if (sql.includes('COUNT')) return [[{ total: 1 }]];
      if (params.at(-1)) return [[]];
      return [[{ id: 1, title: 'Community', image_url: 'card' }]];
    } }) },
    getFiltersForResources: async () => new Map([[1, [{ nameEnglish: 'Health' }]]]),
    getSchedulesForResources: async (_, clock) => { assert.equal(typeof clock.day, 'number'); return new Map(); },
    getTrustedResourceImageKeys: row => [row.image_url],
    getSignedUrlsForImages: async keys => keys.map(key => '/' + key),
    formatTrustedResourceCoordinates: () => '33,-118'
  });
  const query = { view: 'map', filterIds: '1,2', priceIds: '3', cityId: '5', openNow: 'true' };
  const response = await map(query);
  assert.equal(response.code, 200);
  const card = response.body.resources[0];
  assert.equal(card.filters[0], 'Health');
  assert.equal(card.imageUrl, '/card');
  assert.equal(card.schedules, undefined);
  assert.equal(card.description, undefined);
  assert.match(calls[1].sql, /resource_filter_relations/);
  assert.match(calls[1].sql, /resource_price_relations/);
  assert.match(calls[1].sql, /resource_schedules/);
  assert.match(calls[1].sql, /tr.city_id = \?/);
  assert.doesNotMatch(calls[1].sql, /description_english|SELECT DISTINCT/);
  assert.deepEqual(calls[1].params.slice(0, -2), calls[0].params);
  assert.equal((await map({ ...query, page: '2' })).body.total, 1);
});

test('global search rejects non-text or blank searches without querying the database', async () => {
  const search = handler('/search');
  for (const query of [null, ['term'], { term: 'term' }, '  ', '']) {
    assert.equal((await search({ query, language: 'en' })).code, 400);
  }
  assert.equal((await search({ query: 'salud', language: 'fr' })).code, 400);
});

test('global search keeps each localized association independent and binds all 12 text matches', async () => {
  for (const language of ['en', 'es']) {
    const suffix = language === 'en' ? 'english' : 'spanish';
    const calls = [];
    const search = handler('/search', {
      mysqlConnection: { promise: () => ({ query: async (sql, params) => {
        calls.push({ sql, params: Array.from(params) });
        return [[]];
      } }) },
      getSignedUrlsForImages: async () => []
    });
    const query = "People's pantry";
    const response = await search({ query, language });
    assert.equal(response.code, 200);
    assert.equal(calls.length, 3);
    const [events, articles, resources] = calls;
    assert.match(events.sql, /ORDER BY ce.date ASC, ce.time ASC, ce.id ASC/);
    assert.match(articles.sql, /SELECT ac.article_id FROM article_category/);
    assert.match(articles.sql, /SELECT DISTINCT\s+a.id, a.priority, a.publication_date/);
    assert.doesNotMatch(resources.sql, /DISTINCT|LEFT JOIN/);
    assert.match(resources.sql, /WHERE tr.is_active = 1/);
    assert.match(resources.sql, /ORDER BY tr.created_at DESC, tr.id DESC/);
    assert.match(resources.sql, /tr.city_id IN \(SELECT rc.id FROM resource_cities rc/);
    for (const relation of ['filter', 'service', 'price', 'attribute']) {
      assert.ok(resources.sql.includes('FROM resource_' + relation + '_relations'));
    }
    for (const column of ['tr.title', 'tr.information', 'tr.description', 'rf.name', 'rs.name', 'rp.name', 'ra.name']) {
      assert.ok(resources.sql.includes(column + '_' + suffix + ' LIKE ?'));
    }
    for (const { sql, params } of calls) {
      assert.ok(!sql.includes(query));
      assert.equal(sql.split('?').length - 1, params.length);
    }
    assert.deepEqual(resources.params, [...Array(12).fill('%' + query + '%'), 20]);
    assert.deepEqual([events.params.at(-1), articles.params.at(-1), resources.params.at(-1)], [20, 30, 20]);
  }
});

test('global results retain grouped articles and use one Pacific clock for overnight resources', async () => {
  const instant = { day: 0, previousDay: 6, time: '01:10:00' };
  const search = handler('/search', {
    mysqlConnection: { promise: () => ({ query: async sql => {
      if (sql.includes('FROM calendar_event')) return [[{ id: 6, no_distribution: 1 }]];
      if (sql.includes('FROM article a')) return [[{ id: 7, title: 'Receta', image_s3_key: 'a' }]];
      if (sql.includes('FROM trusted_resources')) return [[{ id: 8, title: 'Alimentos', image_url: 'b' }]];
      if (sql.includes('FROM article_category')) return [[{ article_id: 7, categoryName: 'constructor' }]];
      throw Error('Unexpected database read');
    } }) },
    getSignedUrlsForImages: async keys => keys.map(key => '/' + key),
    resourceClock: () => instant,
    getFiltersForResources: async () => new Map([[8, [{ nameSpanish: 'Comida' }]]]),
    getSchedulesForResources: async (ids, clock) => {
      assert.deepEqual(Array.from(ids), [8]);
      assert.equal(clock, instant);
      return new Map([[8, [{ dayOfWeek: 6, openTime: '22:00:00', closeTime: '02:00:00', isOpen: true }]]]);
    }
  });
  const response = await search({ language: 'es', query: 'alimento' });
  assert.equal(response.code, 200);
  const { calendarEvents, articles, trustedResources } = response.body;
  assert.equal(calendarEvents[0].no_distribution, true);
  assert.equal(articles[0].categoryName, 'constructor');
  assert.equal(articles[0].articles[0].imageUrl, '/a');
  assert.equal(trustedResources[0].imageUrl, '/b');
  assert.equal(trustedResources[0].filters[0], 'Comida');
  assert.equal(trustedResources[0].currentStatus, 'Abierto ahora');
});
