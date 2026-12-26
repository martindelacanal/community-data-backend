'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { publicAddress, validateUrl, fetchPage, ingestSource, splitText, plain, retrieveContext, extractPdf } = require('./chatbotKnowledge');
const { MAX_TOTAL_CHUNKS } = require('./chatbotLimits');

test('HTML source text respects hidden ancestors, multiple mains, nested tables and accessible answers', async () => {
  const html = '<title>Public &amp; local</title><nav><main>Menu</main></nav><div hidden><main>Private</main></div>' +
    '<main><header><h2>First section</h2></header><p>Visible &amp; useful</p>' +
    '<div aria-hidden="TRUE"><button aria-expanded="true" aria-controls="draft">Ignore</button></div>' +
    '<p id="draft" hidden>Draft</p><table><tr><th>Clinic</th><th>Hours</th></tr>' +
    '<tr><td>East</td><td><table><tr><td>Monday</td><td>8 AM</td></tr></table></td></tr></table></main>' +
    '<section role="main"><div role="button" aria-controls="a b" aria-expanded="false">Options</div>' +
    '<p hidden id="a">Accessible by bus</p><p aria-hidden="true" id="b">Parking available</p></section>';
  const source = await ingestSource({ url: 'https://example.org/' }, {
    fetcher: async url => ({ buffer: Buffer.from(html), type: 'text/html', url }),
    embedder: async chunks => chunks.map(() => [1])
  });
  const text = source.chunks.map(c => c.text).join('\n');
  assert.equal(source.title, 'Public & local');
  assert.match(text, /First section\nVisible & useful/);
  assert.match(text, /Clinic: East \| Hours: Monday \| 8 AM/);
  assert.match(text, /Accessible by bus\nParking available/);
  assert.doesNotMatch(text, /Private|Menu|Draft|Ignore/);
});

test('plain keeps text order without applying labels to merged table cells', () => {
  assert.equal(plain('<header>Logo</header><article>A<br>B</article><template>Ignore</template>'), 'A\nB');
  assert.equal(plain('<table><tr><th>Site</th><th>Day</th></tr><tr><td colspan="2">Closed</td></tr></table>'), 'Site | Day\nClosed');
  assert.equal(plain('<span>'.repeat(1500) + 'Text' + '</span>'.repeat(1500)), 'Text');
});

test('source URL policy excludes internal addresses, alternate IP formats, ports and credentials', () => {
  for (const url of ['http://www.cdc.gov', 'https://localhost/a', 'https://127.0.0.1/', 'https://2130706433/',
    'https://0x7f000001/', 'https://169.254.169.254/latest/meta-data', 'https://[::1]/',
    'https://[::ffff:127.0.0.1]/', 'https://user:secret@cdc.gov/', 'https://cdc.gov:444/']) {
    assert.throws(() => validateUrl(url), { code: 'chatbot_invalid_url' }, url);
  }
  for (const address of ['10.0.0.1', '172.16.0.1', '192.168.0.1', '100.64.0.1', '224.0.0.1', '::1', 'fc00::1', 'fe80::1', '::ffff:10.0.0.1']) assert.equal(publicAddress(address), false);
  assert.equal(publicAddress('8.8.8.8'), true);
  assert.equal(validateUrl('https://www.cdc.gov/diabetes/#a').href, 'https://www.cdc.gov/diabetes/');
});
test('fetch pins public DNS and checks redirects and every returned address', async () => {
  let requested = 0;
  const request = async (url, options) => {
    requested++;
    const pinned = await new Promise((resolve, reject) => options.httpsAgent.options.lookup('www.cdc.gov', { all: true }, (e, x) => e ? reject(e) : resolve(x)));
    assert.deepEqual(pinned, [{ address: '8.8.8.8', family: 4 }]);
    assert.equal(options.proxy, false); assert.equal(options.maxRedirects, 0);
    return { status: 302, headers: { location: 'https://169.254.169.254/' }, data: '' };
  };
  await assert.rejects(fetchPage('https://www.cdc.gov/', { lookup: async () => [{ address: '8.8.8.8', family: 4 }], request }), { code: 'chatbot_invalid_url' });
  assert.equal(requested, 1);
  await assert.rejects(fetchPage('https://www.cdc.gov/', { lookup: async () => [{ address: '8.8.8.8', family: 4 }, { address: '127.0.0.1', family: 4 }], request }), { code: 'chatbot_invalid_url' });
  assert.equal(requested, 1);
});
test('ingestion removes active HTML, chunks whole document and indexes only once', async () => {
  let calls = 0;
  const body = '<main><h1>Nutrition</h1><p>' + 'Vegetables provide fiber. '.repeat(150) + '</p><script>steal()</script></main>';
  const result = await ingestSource({ url: 'https://www.cdc.gov/nutrition/' }, {
    fetcher: async () => ({ buffer: Buffer.from(body), type: 'text/html', url: 'https://www.cdc.gov/nutrition/' }),
    embedder: async texts => { calls++; return texts.map(() => Array(768).fill(.1)); }
  });
  assert.equal(calls, 1); assert.ok(result.chunks.length > 1);
  assert.ok(result.chunks.every(c => c.text.length <= 1400 && !c.text.includes('steal')));
  assert.equal(result.title, 'Nutrition'); assert.equal(result.sha256.length, 64);
  assert.equal(result.metadata.embeddingDimensions, 768);
  assert.equal(plain('<script>x</script><p>A &amp; B</p>'), 'A & B');
  assert.ok(splitText('abcd '.repeat(1000)).every(s => s.length <= 1400));
});
test('retrieval uses only ready enabled sources, excludes nonpublic internal content and bounds model context', async () => {
  const queries = [];
  const db = { query: async sql => {
    queries.push(sql);
    if (sql.includes('chatbot_search')) throw Object.assign(new Error('legacy schema'), { code: 'ER_NO_SUCH_TABLE' });
    if (sql.includes('chatbot_chunk')) return [Array.from({ length: 15 }, (_, i) => ({ id: i, source_id: 'trusted', title: 'Health', content: 'Nutrition facts '.repeat(200), embedding: Array(768).fill(.1), url: 'https://www.cdc.gov/nutrition/' }))];
    return [[]];
  } };
  const result = await retrieveContext({ db, question: 'Salud y nutrición', locale: 'es', embedder: async () => [Array(768).fill(.1)] });
  assert.equal(result.length, 3); // Diversity cap per uploaded source.
  assert.ok(result.every(c => c.text.length <= 1400 && !('embedding' in c)));
  assert.ok(queries.some(q => q.includes("s.enabled=1 AND s.status='ready'")));
  assert.ok(queries.some(q => q.includes('article_status_id=2')));
  assert.ok(queries.some(q => q.includes('is_active=1')));
  assert.ok(queries.every(q => !q.includes('FROM user') && !q.includes('health_event_answer')));
});

test('web import keeps sibling articles, accordion answers and labeled table rows', async () => {
  const html = '<nav>Site menu</nav><article><header><h2>First pickup</h2></header>' +
    '<p>Bring a bag.</p></article><article><details><summary>When is pickup?</summary>' +
    '<div>Use the published schedule below.</div></details>' +
    '<table><tr><th>Site</th><th>Time</th></tr><tr><td>Hemet</td><td>9 AM</td></tr>' +
    '<tr><td>Perris</td><td>2 PM</td></tr></table><div hidden>draft details</div></article>' +
    '<button aria-controls="faq" aria-expanded="false">What should I bring?</button>' +
    '<div id="faq" hidden aria-hidden="true">A reusable bag.</div>';
  const result = await ingestSource({url:'https://bienestarcommunity.org/test'}, {
    fetcher:async url => ({buffer:Buffer.from(html),type:'text/html',url}),
    embedder:async chunks => chunks.map(() => [1])
  });
  const text = result.chunks.map(c => c.text).join('\n');
  assert.match(text, /First pickup\nBring a bag\./);
  assert.match(text, /When is pickup\?\nUse the published schedule/);
  assert.match(text, /Site: Hemet \| Time: 9 AM\nSite: Perris \| Time: 2 PM/);
  assert.match(text, /What should I bring\?\nA reusable bag\./);
  assert.doesNotMatch(text, /draft details|Site menu/);
});

test('approved UTF-8 text files retain literal content and reject empty, over-limit and binary inputs before embedding', async () => {
  const source = (buffer,mimetype='text/plain') => ({file:{buffer,originalname:'Guía.TXT',mimetype}});
  const captured = [];
  const options = {embedder:async chunks => {captured.push(...chunks); return chunks.map(() => [1]);}};
  const value = '¿Dónde?\r\nSala B <nivel 2> & recepción.';
  for (const mime of ['text/plain','application/octet-stream','']) {
    const result = await ingestSource(source(Buffer.from('\uFEFF'+value),mime), options);
    assert.equal(result.kind, 'text');
    assert.equal(result.url, null);
    assert.equal(result.title, 'Guía.TXT');
    assert.equal(result.chunks[0].text, value.replace('\r\n','\n'));
  }
  const before = captured.length;
  for (const [buffer,code] of [
    [Buffer.from('  \r\n '),'chatbot_source_no_text'], [Buffer.from([0xc3,0x28]),'chatbot_invalid_text'],
    [Buffer.from('binary\0data'),'chatbot_invalid_text'], [Buffer.from('%PDF-1.5'),'chatbot_invalid_text'],
    [Buffer.alloc(1000001,65),'chatbot_source_too_large']
  ]) await assert.rejects(ingestSource(source(buffer),options),{code});
  assert.equal(captured.length,before);
});

test('a short FAQ stays intact across a text file chunk boundary', async () => {
  const first = 'Horario de atención. '.repeat(65).trim();
  const faq = '¿Cómo empezó el programa?\n' + 'La comunidad organizó entregas locales. '.repeat(6).trim();
  const result = await ingestSource({file:{originalname:'faq.txt',mimetype:'text/plain',buffer:Buffer.from(first+'\n\n'+faq)}},
    {embedder:async chunks => chunks.map(() => [1])});
  assert.deepEqual(result.chunks.map(c => c.text), [first,faq]);
});
function pagedKnowledgeFixture(total, relevantOrdinal, fragmentsPerSource = 40) {
  const reads = [];
  const db = { query: async (sql, params = []) => {
    if (sql.includes('chatbot_search')) throw Object.assign(new Error('legacy schema'), { code: 'ER_NO_SUCH_TABLE' });
    if (!sql.includes('chatbot_chunk')) return [[]];
    assert.match(sql, /s.enabled=1 AND s.status='ready'/);
    assert.match(sql, /c.id>\? ORDER BY c.id LIMIT 500/);
    const after = params[0];
    reads.push(after);
    // Leave gaps in IDs, as deletion/reindexing does, to exercise keyset paging.
    const start = after / 2;
    return [Array.from({ length: Math.min(500, total - start) }, (_, index) => {
      const ordinal = start + index + 1;
      return { id: ordinal * 2, source_id: `reference-${Math.ceil(ordinal / fragmentsPerSource)}`,
        title: 'Reference', content: ordinal === relevantOrdinal ? 'Targettopic evidence' : 'Unrelated passage',
        embedding: null, url: 'https://www.cdc.gov/' };
    })];
  } };
  return { db, reads };
}

test('retrieval finds evidence after 500 sources and the former 20,000-fragment cutoff', async () => {
  const f = pagedKnowledgeFixture(24001, 24001);
  let embeddingCalls = 0;
  const result = await retrieveContext({ db: f.db, question: 'Targettopic', embedder: async () => {
    embeddingCalls++;
    throw new Error('Temporary embedding outage');
  } });
  assert.deepEqual(result.map(source => source.id), ['source:reference-601:48002']);
  assert.equal(result[0].text, 'Targettopic evidence');
  assert.equal(embeddingCalls, 1);
  assert.equal(f.reads.length, 49);
  assert.equal(f.reads.at(-1), 48000);
  assert.ok(f.reads.every((after, index) => after === index * 1000));
});

test('retrieval covers the expanded corpus limit without fetching an unused extra batch', async () => {
  const f = pagedKnowledgeFixture(MAX_TOTAL_CHUNKS + 1, MAX_TOTAL_CHUNKS, 200);
  const result = await retrieveContext({ db: f.db, question: 'Targettopic', embedder: async () => [[1, 0]] });
  assert.equal(result.length, 1);
  assert.equal(result[0].id, `source:reference-${Math.ceil(MAX_TOTAL_CHUNKS / 200)}:${MAX_TOTAL_CHUNKS * 2}`);
  assert.equal(f.reads.length, MAX_TOTAL_CHUNKS / 500);
  assert.equal(f.reads.at(-1), (MAX_TOTAL_CHUNKS - 500) * 2);
  assert.ok(result.every(source => source.text.length <= 1400 && !('embedding' in source)));
});

function fixturePdf() {
  const text = 'Healthy meals include vegetables, whole grains and a variety of foods. Ask your healthcare professional for individual guidance.';
  const stream = `BT /F1 12 Tf 40 700 Td (${text}) Tj ET`;
  const objects = ['<< /Type /Catalog /Pages 2 0 R >>', '<< /Type /Pages /Kids [3 0 R] /Count 1 >>',
    '<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>',
    '<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>', `<< /Length ${Buffer.byteLength(stream)} >>\nstream\n${stream}\nendstream`];
  let pdf = '%PDF-1.4\n'; const offsets = [0];
  objects.forEach((value, i) => { offsets.push(Buffer.byteLength(pdf)); pdf += `${i + 1} 0 obj\n${value}\nendobj\n`; });
  const start = Buffer.byteLength(pdf);
  pdf += `xref\n0 6\n0000000000 65535 f \n${offsets.slice(1).map(o => String(o).padStart(10, '0') + ' 00000 n ').join('\n')}\ntrailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n${start}\n%%EOF`;
  return Buffer.from(pdf);
}
test('PDF extraction handles actual searchable PDF bytes in isolated worker', async () => {
  const result = await extractPdf(fixturePdf());
  assert.match(result.text, /Healthy meals include vegetables/);
  assert.equal(result.pages, 1);
  assert.throws(() => extractPdf(Buffer.from('not a pdf')), { code: 'chatbot_invalid_pdf' });
});
module.exports = { fixturePdf };

function internalFixture({ articles = [], resources = [], calendar = [], external = [] } = {}) {
  const calls = [];
  return { calls, query: async (sql, params = []) => {
    calls.push({ sql, params });
    if (sql.includes('chatbot_search')) throw Object.assign(new Error('legacy schema'), { code: 'ER_NO_SUCH_TABLE' });
    if (sql.includes('chatbot_chunk')) return [external];
    const rows = sql.includes('FROM article a') ? articles : sql.includes('FROM trusted_resources r') ? resources : calendar;
    return [rows.filter(row => row.id > params.at(-1)).slice(0, 200)];
  } };
}

test('calendar counts use every active published event at the exact site, retaining its dates and excluding cancellations', async () => {
  const school = { location_id: 21, organization: 'Testville Saint Meadow High School', community_city: 'Testville: St. Meadow High School' };
  const calendar = Array.from({ length: 11 }, (_, i) => ({ ...school, id: i + 1, no_distribution: '0', date: '2028-01-' + String(1 + i % 6).padStart(2, '0') }));
  calendar.push({ ...school, id: 12, date: '2028-01-31', no_distribution: '1' },
    { id: 13, location_id: 22, date: '2028-02-01', organization: 'Saint Meadow High School North', community_city: 'Testville: St. Meadow High School North' },
    { id: 14, location_id: 23, date: '2028-02-02', organization: 'Food Depot', community_city: 'Broadvale: Testville Community Hall', address: 'Testville Avenue' });
  for (const [question, locale, expected, rows] of [
    ['How many distrbutions are there at the Saint Meadow Highschool?', 'en', /11 distributions in St\. Meadow High School, Testville/, 12],
    ['¿Cuántas distrbuciones tiene Saint Meadow Highschool en Testville?', 'es', /11 distribuciones en St\. Meadow High School, Testville/, 12],
    ['¿Me puedes decir la cantidad de repartos en St. Meadow High School?', 'es', /11 distribuciones/, 12],
    ['What is the total number of food distributions at St Meadow High School?', 'en', /11 distributions/, 12],
    ['How many food distributions does Testville Saint Meadow High School have?', 'en', /11 distributions/, 12],
    ['¿Cuántos repartos hay en la ciudad de Testville?', 'es', /12 distribuciones en Testville/, 13],
    ['How many upcoming distributions are there?', 'en', /13 distributions/, 14]
  ]) {
    const db = internalFixture({calendar});
    const { directAnswer } = await retrieveContext({ db, question, locale, route:'calendar', calendarCountOnly:true });
    assert.match(directAnswer.content, expected);
    assert.match(directAnswer.content, locale === 'es' ? /1 aviso sin reparto/ : /1 no-distribution notice/);
    assert.match(directAnswer.content, /2028-01-06/);
    assert.doesNotMatch(directAnswer.content, /2028-01-31/);
    assert.equal(directAnswer.citationIds.length, rows);
    assert.equal(directAnswer.validationSources.length, rows);
    assert.equal(directAnswer.sources[0].url, '/calendar');
    assert.equal(db.calls.length,1);
    assert.match(db.calls[0].sql, /ce.enabled='Y' AND l.enabled='Y' AND ce.date>=\?/);
  }
});

test('ambiguous or unrecognized venues, unsupported time filters and dates versus event counts never yield an unfiltered total', async () => {
  const calendar = [
    { id: 1, date: '2028-01-03', location_id: 1, organization: 'Saint Milo', community_city: 'City A: St. Milo' },
    { id: 2, date: '2028-01-04', location_id: 2, organization: 'Saint Milo', community_city: 'City B: St. Milo', no_distribution: '1' }
  ];
  const run = (question, extra = {}) => retrieveContext({ db: internalFixture({calendar}), question, route: 'calendar', calendarCountOnly: true, ...extra });
  assert.match((await run('How many distributions at Saint Milo?')).directAnswer.content, /multiple calendar locations/);
  const zero = (await run('How many distributions at Saint Milo in City B?')).directAnswer;
  assert.match(zero.content, /0 distributions/);
  assert.doesNotMatch(zero.content, /2028-01-04/);
  assert.deepEqual(zero.citationIds, ['calendar:2']);
  for (const q of ['How many distributions at Saint?', 'How many distributions last year?', 'How many distribution dates are there?',
    'How many distributions in December?', 'How many distributions at Saint Milo on Friday?', '¿Cuántos repartos hubo ayer?']) {
    assert.deepEqual(await run(q), []);
  }
  assert.deepEqual(await run('How many distributions?', {history:[{role:'user',text:'Food in City B'}]}), []);
});

test('link requests open only a supported public section while article searches and calendar dates use retrieval', () => {
  const { sectionNavigation, sectionLinkReply } = require('./chatbotNavigation');
  for (const [question, locale, id, path] of [
    ['¿Cómo abro la sección de artículos?', 'es', 'navigation:articles', '/articles'],
    ['Show me the articles page, please', 'en', 'navigation:articles', '/articles'],
    ['Quiero ver el directorio de recursos confiables', 'es', 'navigation:resources', '/trusted-resources'],
    ['Open the trusted resource directory', 'en', 'navigation:resources', '/trusted-resources'],
    ['Llévame al calendario de distribuciones', 'es', 'calendar:current', '/calendar'],
    ['Dame el enlace al calendario de repartos', 'es', 'calendar:current', '/calendar'],
    ['Take me to the calendar', 'en', 'calendar:current', '/calendar']
  ]) {
    const reply = sectionNavigation(question, locale);
    assert.equal(reply.sources[0].url, path);
    assert.deepEqual(reply.citationIds, [id]);
    assert.equal(reply.status, 'complete');
    assert.match(reply.content, locale === 'es' ? /^Abre / : /^Open /);
  }
  for (const question of ['calendario', 'Show me the distribution calendar', 'Quiero ver las próximas distribuciones',
    'Open the article about diabetes', 'Where is a clinic near me?', 'Open the articles page and tell me a dose',
    'How do I access the private directory?', 'Open https://other.example/calendar']) {
    assert.equal(sectionNavigation(question, 'en'), null);
  }
  for (const route of ['private', 'cooking', '__proto__']) assert.equal(sectionLinkReply(route, 'es'), null);
});

test('an empty targeted search answers in the requested language using just the relevant public catalog', async () => {
  const fixture = {
    articles: [{ id: 1, title_en: 'Community articles', slug_en: 'housing', content_en: 'Our housing publication' }],
    resources: [{ id: 1, title_english: 'Community resources', information_english: 'Housing services', city: 'Riverside' }],
    calendar: [{ id: 1, date: '2027-02-03', community_city: 'Riverside', address: 'Site 1' }]
  };
  for (const [question, route, locale, location, table, id, message] of [
    ['Any Community articles about audiology?', 'articles', 'en', '', 'FROM article a', 'navigation:articles', /no published articles matching/i],
    ['¿Hay artículos sobre audiología?', 'articles', 'es', '', 'FROM article a', 'navigation:articles', /artículos publicados que coincidan/],
    ['¿Hay recursos de audiología?', 'resources', 'es', '', 'FROM trusted_resources r', 'navigation:resources', /recursos del directorio que coincidan/],
    ['Audiology resources in Riverside', 'resources', 'en', 'Riverside', 'FROM trusted_resources r', 'navigation:resources', /city or ZIP/],
    ['¿Hay repartos en Banning?', 'calendar', 'es', 'Banning', 'FROM calendar_event', 'calendar:current', /fechas de distribución próximas.*ciudad/],
    ['Food pickup in Banning?', 'calendar', 'en', 'Banning', 'FROM calendar_event', 'calendar:current', /upcoming distribution dates.*city/i]
  ]) {
    const db = internalFixture(fixture);
    const { directAnswer } = await retrieveContext({ db, question, route, locale, location, embedder: () => assert.fail('no embedding for a public catalog search') });
    assert.equal(db.calls.length, 1);
    assert.ok(db.calls[0].sql.includes(table));
    assert.deepEqual(directAnswer.citationIds, [id]);
    assert.equal(directAnswer.sources[0].id, id);
    assert.match(directAnswer.content, message);
  }
  const db = { query: () => { throw Error('catalog unavailable'); } };
  await assert.rejects(retrieveContext({db, question:'Any articles about audiology?', route:'articles'}), /catalog unavailable/);
});

test('semantic routes select the intended source collection when keyword rules would choose a different topic', async () => {
  const calendar = [{id:1,date:'2027-01-03',organization:'Community',address:'100 Main St',community_city:'Riverside'}];
  const articles = [{id:1,title_en:'Eating well',slug_en:'eating-well',content_en:'Balanced meals support good health.'}];
  const resources = [{id:1,title_english:'Public library',city:'Riverside',services:'Books and activities'}];
  for (const [question,route,prefix] of [
    ['When can I pick up my free groceries?','calendar','calendar:'],
    ['What did the site publish about eating well?','articles','article:'],
    ['Is there a public library?','resources','resource:']
  ]) {
    const db = internalFixture({calendar,articles,resources});
    const passages = await retrieveContext({db,question,route,embedder:()=>assert.fail('navigation uses the live catalog')});
    assert.ok(passages[0].id.startsWith(prefix));
    assert.ok(db.calls.every(c => !c.sql.includes('chatbot_chunk')));
  }
  for (const [question,route] of [
    ['How should I store eggplant from the food distribution?','cooking'],
    ['What do trusted resources say about blood pressure?','education']
  ]) {
    const db = internalFixture({calendar, external:[{id:1,source_id:'guide',title:'Approved guide',content:'Eggplant storage and blood pressure guide',embedding:[1,0]}]});
    const passages = await retrieveContext({db,question,route,embedder:async()=>[[1,0]]});
    assert.ok(passages.some(p => p.id.startsWith('source:')));
    assert.ok(db.calls.every(c => !c.sql.includes('calendar_event')));
  }
});

test('default distribution questions list every published date beyond eight passages and 120 days, including cancellations', async () => {
  const calendar = Array.from({ length: 425 }, (_, i) => ({ id: i + 1, date: `2027-01-${String(i % 25 + 1).padStart(2, '0')}`, no_distribution: i % 25 === 24 ? '1' : '0', time: '9:00 AM' }));
  for (const question of ['¿Cuáles son las próximas distribuciones?', 'What are the upcoming distributions?']) {
    const db = internalFixture({ calendar });
    const { directAnswer } = await retrieveContext({ db, question, locale: 'es', embedder: () => assert.fail('calendar must not use external search') });
    for (let day = 1; day <= 25; day++) assert.ok(directAnswer.content.includes(`2027-01-${String(day).padStart(2, '0')}`));
    assert.match(directAnswer.content, /2027-01-25: 17 avisos sin distribución/);
    assert.equal(directAnswer.validationSources.length, 425);
    assert.equal(directAnswer.sources[0].url, '/calendar');
    assert.equal(db.calls.length, 3);
    assert.ok(db.calls.every(({ sql }) => !sql.includes('120 DAY') && !sql.includes('CURDATE()')));
  }
});

test('calendar uses California date at the UTC midnight boundary', async () => {
  const { calendarRows } = require('./chatbotKnowledge');
  const db = internalFixture();
  await calendarRows(db, new Date('2026-10-31T01:00:00Z'));
  assert.equal(db.calls[0].params[0], '2026-10-30');
});

test('resource search covers more than 600 resources and uses city and service metadata', async () => {
  const resources = Array.from({ length: 1075 }, (_, i) => ({ id: i + 1, title_english: `Center ${i}`, city: i === 1074 ? 'Los Angeles - Downtown/East Side' : 'Banning',
    services: i === 1074 ? 'Mental health counseling Salud mental' : 'Housing Vivienda', information_english: 'Public community services.' }));
  const db = internalFixture({ resources });
  const result = await retrieveContext({ db, question: 'Mental health resources in Los Angeles', location: 'Los Angeles' });
  assert.equal(result.length, 1);
  assert.match(result[0].id, /^resource:1075:/);
  assert.equal(result[0].url, '/trusted-resource/1075');
  assert.match(result[0].text, /Mental health counseling/);
  assert.equal(db.calls.filter(c => c.sql.includes('FROM trusted_resources r')).length, 6);
  assert.ok(db.calls.every(c => !c.sql.includes('chatbot_chunk')));
});

test('resource details after the first 1400 characters remain searchable', async () => {
  const db = internalFixture({ resources: [{ id: 1, title_english: 'Community center', information_english: 'General introduction. '.repeat(150) + 'Specialized audiology services.', city: 'Los Angeles' }] });
  const result = await retrieveContext({ db, question: 'audiology resources' });
  assert.equal(result.length, 1);
  assert.match(result[0].text, /Specialized audiology/);
  assert.ok(result[0].text.length <= 1400);
});

test('unknown cities and ZIPs do not silently return options from a different city', async () => {
  const db = internalFixture({ resources: [{ id: 1, title_english: 'Health clinic', city: 'Banning', address: '123 Main St 92220' }] });
  for (const location of ['Los Angeles', '99999']) {
    const result = await retrieveContext({ db, question: `Health resources in ${location}`, location });
    assert.equal(result.directAnswer.sources[0].id, 'navigation:resources');
    assert.equal(result.directAnswer.sources[0].url, '/trusted-resources');
    assert.match(result.directAnswer.content, /no matching directory resources.*city or ZIP/i);
  }
});

test('internal articles matched by tags remain available ahead of high-scoring external sources', async () => {
  const db = internalFixture({ articles: [{ id: 1, title_en: 'Healthy living', slug_en: 'healthy-living', tags: 'diabetes', content_en: 'A balanced diet can support general health.' }],
    external: Array.from({ length: 10 }, (_, i) => ({ id: i + 1, source_id: `s${i}`, title: 'Diabetes health', content: 'Diabetes health information.', embedding: [1, 0] })) });
  const result = await retrieveContext({ db, question: 'Tell me about diabetes', embedder: async () => [[1, 0]] });
  assert.equal(result[0].id, 'article:1:0');
  assert.equal(result[0].url, '/article/healthy-living');
  assert.match(result[0].text, /diabetes/);
  assert.equal(result.length, 8);
});

test('changing from calendar to default health resources does not inherit calendar intent', async () => {
  const db = internalFixture({ resources: [{ id: 1, title_english: 'Health services', information_english: 'Community health resources.' }] });
  const result = await retrieveContext({ db, question: 'Where can I find health resources?', history: [{ role: 'user', text: 'What are the upcoming distributions?' }] });
  assert.match(result[0].id, /^resource:/);
  assert.ok(db.calls.every(c => !c.sql.includes('calendar_event')));
});

test('a city answer continues a resource search after the assistant requests location', async () => {
  const db = internalFixture({ resources: [{ id: 1, title_english: 'Health services', city: 'Los Angeles' }] });
  const result = await retrieveContext({ db, question: 'Los Angeles', location: 'Los Angeles', history: [
    { role: 'user', text: 'Health resources near me' }, { role: 'assistant', text: 'Which city or ZIP code would you like to search?' }
  ] });
  assert.match(result[0].id, /^resource:/);
  assert.ok(db.calls.every(c => !c.sql.includes('chatbot_chunk')));
});

test('distribution city follow-ups retain calendar intent across two turns and never substitute other services', async () => {
  const db = internalFixture({ calendar: [
    { id: 1, date: '2026-11-06', organization: 'Local food distribution', community_city: 'San Bernardino: Local site', address: '100 Main St, San Bernardino, CA 92411' },
    { id: 2, date: '2026-11-05', organization: 'Riverside food distribution', community_city: 'Riverside: Local site', address: '200 Main St, Riverside, CA 92504' },
    { id: 3, date: '2026-11-05', organization: 'Unrelated site', community_city: 'Rialto: Riverside venue', address: '1411 S Riverside Avenue, Rialto, CA 92376' }
  ], resources: [{ id: 1, title_english: 'Health resources', city: 'Riverside', information_english: 'Food distribution calendar referrals and health services.' }],
  articles: [{ id: 1, title_en: 'Food distributions', slug_en: 'food-distributions', content_en: 'Food distribution information.' }] });
  const history = [{ role: 'user', text: 'What are the upcoming distributions?' }, { role: 'assistant', text: 'See the published calendar dates.' }];
  const first = 'Adónde puedo ir? Vivo en San bernardino';
  const firstResult = await retrieveContext({ db, question: first, location: 'San bernardino', history });
  assert.deepEqual(firstResult.map(source => source.id), ['calendar:1']);
  history.push({ role: 'user', text: first }, { role: 'assistant', text: 'There are food distributions in San Bernardino.' });
  const secondResult = await retrieveContext({ db, question: 'y en Riverside?', location: 'Riverside', history });
  assert.deepEqual(secondResult.map(source => source.id), ['calendar:2']);
  assert.ok(db.calls.every(call => !call.sql.includes('FROM trusted_resources') && !call.sql.includes('chatbot_chunk')));
});

test('English location follow-ups and plain city answers preserve a calendar search', async () => {
  const db = internalFixture({ calendar: [{ id: 1, date: '2026-11-05', organization: 'Food site', community_city: 'Riverside', address: 'Main St 92504' }] });
  const history = [{ role: 'user', text: 'What are the upcoming distributions?' }, { role: 'assistant', text: 'Published calendar dates.' }];
  for (const question of ['Where can I go? I live in Riverside', 'Riverside']) {
    const result = await retrieveContext({ db, question, location: 'Riverside', history });
    assert.deepEqual(result.map(source => source.id), ['calendar:1']);
  }
});

test('city matching uses the city field rather than another city name in a street or venue', async () => {
  const { matchesLocation } = require('./chatbotNavigation');
  assert.equal(matchesLocation('Rialto: Riverside center', '1411 S Riverside Ave, Rialto, CA 92376', 'Riverside'), false);
  assert.equal(matchesLocation('Riverside: Community Church', '4850 Jurupa Ave, Riverside, CA 92504', 'Riverside'), true);
  assert.equal(matchesLocation('Riverside', 'Main St 92504', '92504'), true);
  assert.equal(matchesLocation('North Bannington', '123 Main St', 'Banning'), false);
  const db = internalFixture({ resources: [{ id: 1, title_english: 'Health clinic', city: 'Rialto', address: '1411 Riverside Ave, Rialto, CA 92376' }] });
  const result = await retrieveContext({ db, question: 'Health resources in Riverside', location: 'Riverside' });
  assert.equal(result.directAnswer.sources[0].id, 'navigation:resources');
});

test('an explicit new directory topic replaces calendar intent even when prefixed with and', async () => {
  const db = internalFixture({ resources: [{ id: 1, title_english: 'Central Park', city: 'Riverside', services: 'Public park recreation' }] });
  const result = await retrieveContext({ db, question: 'Y parques en Riverside?', location: 'Riverside', history: [{ role: 'user', text: 'Próximas distribuciones' }] });
  assert.match(result[0].id, /^resource:/);
  assert.ok(db.calls.every(call => !call.sql.includes('calendar_event')));
});

test('explicit article discovery cites internal articles without consulting external pages', async () => {
  const db = internalFixture({ articles: [{ id: 1, title_en: 'Healthy living', slug_en: 'healthy-living', tags: 'diabetes', content_en: 'General educational content about diabetes.' }] });
  const result = await retrieveContext({ db, question: 'What articles do you have about diabetes?' });
  assert.match(result[0].id, /^article:/);
  assert.ok(db.calls.every(c => !c.sql.includes('chatbot_chunk')));
});

test('food received at a distribution retrieves cooking evidence instead of calendar dates or pharmacies', async () => {
  const db = internalFixture({ calendar: [{ id: 1, date: '2026-11-03', no_distribution: 0 }],
    resources: [{ id: 1, title_spanish: 'Farmacia', information_spanish: 'Recetas médicas.' }],
    external: [{ id: 1, source_id: 'fruit', title: 'Fruit recipes', content: 'Strawberries in a fruit salad.', embedding: null }] });
  const result = await retrieveContext({ db, question: 'Me dieron muchas fresas en el último reparto. ¿Qué puedo hacer con ellas?', embedder: async () => { throw Error('offline'); } });
  assert.ok(result.some(source => source.id === 'source:fruit:1'));
  assert.ok(result.every(source => !/^(calendar|resource):/.test(source.id)));
  assert.ok(db.calls.every(call => !call.sql.includes('calendar_event')));
  assert.ok(db.calls.every(call => !call.sql.includes('FROM trusted_resources')));
});

test('regional ingredient aliases retrieve exact ingredient evidence without an embedding provider', async () => {
  const db = internalFixture({ external: [
    { id: 1, source_id: 'pineapple', title: 'Pineapple recipes', content: 'Pineapple fruit salad.', embedding: null },
    { id: 2, source_id: 'banana', title: 'Banana recipes', content: 'Banana bread recipe.', embedding: null }
  ] });
  for (const question of ['recetas con ananá', 'recetas con piña']) {
    const result = await retrieveContext({ db, question, embedder: async () => { throw Error('offline'); } });
    assert.equal(result[0].id, 'source:pineapple:1');
  }
});

test('a new food question does not inherit a previous calendar location prompt', async () => {
  const db = internalFixture({ external: [{ id: 1, source_id: 'eggplant', title: 'Eggplant dip', content: 'Eggplant recipe preparation.', embedding: null }] });
  const result = await retrieveContext({ db, question: 'Gracias, recibimos muchas berenjenas. ¿Cómo podemos prepararlas o conservarlas?', history: [
    { role: 'user', text: '¿Cuáles son las próximas distribuciones?' },
    { role: 'assistant', text: 'Consulta el calendario. ¿En qué ciudad o código postal buscas?' }
  ], embedder: async () => { throw Error('offline'); } });
  assert.equal(result[0].id, 'source:eggplant:1');
  assert.ok(db.calls.every(call => !call.sql.includes('calendar_event')));
});

test('parks, senior centers and educational centers use the internal directory', async () => {
  for (const [question, title, services] of [
    ['Qué parques gratuitos hay en San Bernardino?', 'Central Park', 'Recreation park'],
    ['recomendación de centros para adultos mayores', 'Senior Center', 'Senior activities'],
    ['un listado de centros educativos', 'Community School', 'Educational programs']
  ]) {
    const db = internalFixture({ resources: [{ id: 1, title_english: title, services, city: 'San Bernardino' }] });
    const result = await retrieveContext({ db, question });
    assert.match(result[0].id, /^resource:/);
    assert.ok(db.calls.every(call => !call.sql.includes('chatbot_chunk')));
  }
});

test('a request for actual senior-center locations keeps the previous directory topic', async () => {
  const db = internalFixture({ resources: [{ id: 1, title_english: 'Senior Center', services: 'Senior activities' }] });
  const result = await retrieveContext({ db, question: 'pero donde me recomendaste ir? dame opciones de lugares', history: [
    { role: 'user', text: 'recomendación de centros para adultos mayores' },
    { role: 'assistant', text: '¿En qué ciudad o código postal buscas?' }
  ] });
  assert.match(result[0].id, /^resource:/);
});

test('a new health topic after a location question does not inherit resource discovery', async () => {
  const db = internalFixture({ external: [{ id: 1, source_id: 'influenza', title: 'Influenza', content: 'Influenza general education.', embedding: null }] });
  const result = await retrieveContext({ db, question: 'Información general sobre influenza', history: [
    { role: 'user', text: '¿Dónde puedo encontrar recursos de salud?' },
    { role: 'assistant', text: '¿En qué ciudad o código postal buscas?' }
  ], embedder: async () => { throw Error('offline'); } });
  assert.equal(result[0].id, 'source:influenza:1');
});

test('food storage follow-ups preserve the ingredient while a new recipe ingredient replaces it', () => {
  const { searchQuestion } = require('./chatbotNavigation');
  const history = [{ role: 'user', text: 'recetas con fresas' }, { role: 'assistant', text: '¿Quieres saber cómo guardarlas?' }];
  assert.match(searchQuestion('¿Y cómo conservarlas?', history), /fresas/);
  assert.match(searchQuestion('¿Cómo guardarlas?', history), /fresas/);
  assert.match(searchQuestion('Más recetas', history), /fresas/);
  assert.equal(searchQuestion('Y recetas con ananá', history), 'Y recetas con ananá');
});


test('indexed retrieval uses translated search terms, reranks candidates and never scans the corpus', async () => {
  const calls=[];
  const db={query:async(sql,params)=>{
    calls.push({sql,params});
    if(sql.includes('MATCH('))return[[{chunk_id:300001,source_id:'pdf-late'}]];
    if(sql.includes('c.embedding')){
      assert.match(sql,/c.id IN/);
      return[[{id:300001,source_id:'pdf-late',title:'Guide',content:'Dietary fiber supports nutrition.',embedding:[1,0],url:null}]];
    }
    return[[]];
  }};
  const result=await retrieveContext({db,question:'Información sobre fibra',searchTerms:'fiber fibra dietary',embedder:async()=>[[1,0]]});
  assert.equal(result[0].id,'source:pdf-late:300001');
  assert.match(calls.find(call=>call.sql.includes('MATCH(')).params[0],/fiber/);
  assert.equal(calls.filter(call=>call.sql.includes('c.embedding')).length,1);
});


test('an indexed query without matches avoids a corpus scan and embedding request', async () => {
  let queries=0;
  const db={query:async sql=>{queries++;assert.ok(!sql.includes('c.embedding'));return[[]];}};
  const result=await retrieveContext({db,question:'Unmatchedtopic',embedder:()=>assert.fail('no candidates need embeddings')});
  assert.deepEqual(result,[]);assert.ok(queries>0);
});
