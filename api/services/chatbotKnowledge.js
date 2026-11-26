'use strict';

const crypto = require('node:crypto');
const dns = require('node:dns').promises;
const https = require('node:https');
const path = require('node:path');
const { fork } = require('node:child_process');
const axios = require('axios');
const { observeProvider } = require('./chatbotProviderUsage');
const cheerio = require('cheerio');
const { healthFairContext, publishedOrganizationSources } = require('./chatbotPublicListings');
const ipaddr = require('ipaddr.js');
const { MAX_TOTAL_CHUNKS, MAX_SOURCE_CHUNKS } = require('./chatbotLimits');
const { indexedCandidates, serializedScan } = require('./chatbotSearch');
const { calendarCountRequest, resolveCountScope, calendarCountReply } = require('./chatbotCalendarCount');
const { calendarListingReply, classifiedCalendarListing, knownCalendarPlace, approvedDistributionEvidence } = require('./chatbotCalendarListing');
const { normalize, calendarIntent, resourceIntent, articleIntent, foodPreparationIntent, calendarOverview, searchQuestion, matchesLocation, calendarReply, sectionLinkReply } = require('./chatbotNavigation');

const MAX_BYTES = 10 * 1024 * 1024;
const MAX_TEXT = 1000000;
const EMBEDDING_MODEL = 'gemini-embedding-001';
function fail(code, status = 400) { return Object.assign(new Error(code), { code, status }); }
function cleanWhitespace(text) {
  return text.replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/g, '').replace(/[ \t]+/g, ' ').replace(/ *\n\s*/g, '\n').trim();
}
function plain(value) {
  const raw = String(value || '');
  if (!/[<&]/.test(raw)) return cleanWhitespace(raw);
  const $ = cheerio.load(raw);
  const disclosurePanels = new Set();
  $('button[aria-expanded][aria-controls],[role="button"][aria-expanded][aria-controls]').each((_, el) => {
    if ($(el).closest('[hidden],[aria-hidden="true"],nav,footer,form,template').length) return;
    for (const id of $(el).attr('aria-controls').trim().split(/\s+/)) if (id) disclosurePanels.add(id);
  });
  // Collapsed answers that a visible button can open belong to the public page.
  $('[id][hidden],[id][aria-hidden="true"]').each((_, el) => {
    if (disclosurePanels.has(el.attribs.id)) $(el).removeAttr('hidden').removeAttr('aria-hidden');
  });
  $('head,script,style,noscript,iframe,svg,nav,footer,form,template,[hidden],[aria-hidden="true"]').remove();
  $('header').filter((_, el) => !$(el).parents('main,article,section,[role="main"]').length).remove();
  $('br').replaceWith('\n');
  $('p,div,li,h1,h2,h3,h4,h5,h6,section,article,summary,details,dt,dd,blockquote,figcaption,button[aria-expanded]').before('\n').after('\n');
  // Repeat simple column headings with each record so a retrieved row remains
  // meaningful when its table spans multiple search fragments.
  $('table').get().reverse().forEach(table => {
    const rows = $(table).find('tr').filter((_, row) => $(row).closest('table')[0] === table).get();
    const first = $(rows[0]).children('th,td');
    const headings = first.length && first.filter('th').length === first.length &&
      !$(table).find('[colspan],[rowspan]').length ? first.map((_, el) => $(el).text().replace(/\s+/g, ' ').trim()).get() : [];
    for (const [index, row] of rows.entries()) {
      const cells = $(row).children('td,th');
      const values = cells.map((i, el) => {
        const cell = $(el).text().replace(/\s+/g, ' ').trim();
        const heading = index && headings.length === cells.length && headings[i];
        return heading && heading.length <= 100 ? heading + ': ' + cell : cell;
      }).get();
      $(row).replaceWith($('<div>').text('\n' + values.join(' | ') + '\n'));
    }
  });
  return cleanWhitespace($.root().text());
}
function publicAddress(address) {
  try {
    let ip = ipaddr.parse(address);
    if (ip.kind() === 'ipv6' && ip.isIPv4MappedAddress()) ip = ip.toIPv4Address();
    return ip.range() === 'unicast';
  } catch { return false; }
}
function validateUrl(raw) {
  let url;
  try { url = new URL(raw); } catch { throw fail('chatbot_invalid_url'); }
  const host = url.hostname.replace(/^\[|\]$/g, '').toLowerCase();
  if (url.protocol !== 'https:' || url.username || url.password || (url.port && url.port !== '443')
    || !host.includes('.') || host.endsWith('.') || /(^|\.)(localhost|local|internal|test|invalid|example)$/.test(host)
    || (ipaddr.isValid(host) && !publicAddress(host)) || raw.length > 2048) throw fail('chatbot_invalid_url');
  url.hash = '';
  return url;
}
async function fetchPage(raw, { lookup = dns.lookup, request = axios.get } = {}, redirects = 0) {
  const url = validateUrl(raw);
  let addresses;
  try { addresses = await lookup(url.hostname, { all: true, verbatim: true }); } catch { throw fail('chatbot_source_unreachable'); }
  if (!addresses.length || addresses.some(({ address }) => !publicAddress(address))) throw fail('chatbot_invalid_url');
  const selected = addresses[0];
  // Pin the approved resolution for the TLS socket: no second DNS lookup/rebinding.
  const agent = new https.Agent({ keepAlive: false, lookup: (host, options, cb) => {
    if (options?.all) cb(null, [selected]); else cb(null, selected.address, selected.family);
  } });
  let response;
  try {
    response = await request(url.href, { httpsAgent: agent, proxy: false, maxRedirects: 0,
      timeout: 12000, maxContentLength: MAX_BYTES, maxBodyLength: MAX_BYTES, responseType: 'arraybuffer',
      headers: { 'User-Agent': 'BienestarCommunity-Knowledge/1.0', Accept: 'text/html,application/pdf,text/plain' },
      validateStatus: status => status >= 200 && status < 400 });
  } catch { throw fail('chatbot_source_unreachable'); }
  finally { agent.destroy(); }
  if (response.status >= 300) {
    if (redirects >= 3 || !response.headers.location) throw fail('chatbot_source_unreachable');
    return fetchPage(new URL(response.headers.location, url).href, { lookup, request }, redirects + 1);
  }
  const buffer = Buffer.from(response.data);
  if (buffer.length > MAX_BYTES) throw fail('chatbot_source_too_large', 413);
  const type = String(response.headers['content-type'] || '').split(';')[0].trim().toLowerCase();
  if (!['text/html', 'application/xhtml+xml', 'application/pdf', 'text/plain'].includes(type)) throw fail('chatbot_source_type');
  return { buffer, type, url: url.href };
}
let pdfTail = Promise.resolve();
function extractPdf(buffer) {
  if (buffer.subarray(0, 5).toString() !== '%PDF-') throw fail('chatbot_invalid_pdf');
  // Imports may overlap network/indexing work; only one memory-heavy PDF worker runs.
  const extraction = pdfTail.then(() => new Promise((resolve, reject) => {
    const worker = fork(path.join(__dirname, 'chatbotPdfWorker.js'), [], {
      execArgv: ['--max-old-space-size=192'], stdio: ['ignore', 'ignore', 'ignore', 'ipc'], serialization: 'advanced',
      windowsHide: true
    });
    let settled = false;
    const finish = (error, value) => {
      if (settled) return; settled = true; clearTimeout(timer); worker.kill();
      if (error) reject(error); else resolve(value);
    };
    const timer = setTimeout(() => finish(fail('chatbot_pdf_timeout')), 30000);
    worker.once('message', result => result.error ? finish(fail(result.error)) : finish(null, result));
    worker.once('error', () => finish(fail('chatbot_invalid_pdf')));
    worker.once('exit', () => { if (!settled) finish(fail('chatbot_invalid_pdf')); });
    worker.send({ buffer, maxText: MAX_TEXT });
  }));
  pdfTail = extraction.catch(() => {});
  return extraction;
}
function splitText(text, size = 1400, overlap = 180) {
  const chunks = [];
  for (let start = 0; start < text.length;) {
    let end = Math.min(start + size, text.length);
    if (end < text.length) {
      const window = text.slice(start, end + 1);
      const line = window.lastIndexOf('\n');
      const boundary = line >= size * .8 ? line : Math.max(line, window.lastIndexOf(' '));
      if (boundary > size / 2) end = start + boundary;
    }
    const value = text.slice(start, end).trim(); if (value) chunks.push(value);
    if (end === text.length) break;
    start = end - overlap;
  }
  return chunks;
}
async function embed(texts, taskType, env = process.env, http = axios, providerUsage) {
  const key = env.CHATBOT_GEMINI_API_KEY || env.GEMINI_API_KEY;
  if (!key) throw fail('chatbot_not_configured', 503);
  const result = [];
  // Batch indexing embeds each fragment once; chat only embeds the short question.
  for (let i = 0; i < texts.length; i += 100) {
    try {
      const response = await observeProvider(providerUsage, 'embedding', EMBEDDING_MODEL, () => http.post(`https://generativelanguage.googleapis.com/v1beta/models/${EMBEDDING_MODEL}:batchEmbedContents`, {
        requests: texts.slice(i, i + 100).map(text => ({ model: `models/${EMBEDDING_MODEL}`,
          content: { parts: [{ text }] }, taskType, outputDimensionality: 768 }))
      }, { headers: { 'x-goog-api-key': key }, timeout: 25000, maxContentLength: 4 * 1024 * 1024 }));
      const vectors = response.data.embeddings?.map(e => e.values);
      if (!Array.isArray(vectors) || vectors.length !== Math.min(100, texts.length - i)
        || vectors.some(v => !Array.isArray(v) || v.length !== 768 || v.some(x => !Number.isFinite(x)))) throw Error();
      result.push(...vectors);
    } catch { throw fail('chatbot_index_unavailable', 503); }
  }
  return result;
}
function uploadedFileKind(file) {
  if (/\.txt$/i.test(file.originalname || '')) {
    return ['', 'text/plain', 'application/octet-stream'].includes(file.mimetype || '') ? 'text' : null;
  }
  return file.mimetype === 'application/pdf' ? 'pdf' : null;
}
function uploadedText(buffer) {
  let value;
  try { value = new TextDecoder('utf-8', {fatal:true}).decode(buffer); }
  catch { throw fail('chatbot_invalid_text'); }
  if (/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/.test(value) || /^%PDF-/i.test(value)) throw fail('chatbot_invalid_text');
  return value.replace(/\r\n?/g, '\n');
}
function chunkTextFile(text) {
  const size = 1400;
  const chunks = [];
  let current = '';
  // Keep an editor's short FAQ or site description together. A single long
  // section uses the same bounded, overlapping fragments as other sources.
  for (const paragraph of text.split(/\n(?:[^\S\n]*\n)+/)) {
    const block = paragraph.trim();
    if (!block) continue;
    if (current && current.length + block.length + 2 > size) {
      chunks.push(current);
      current = '';
    }
    if (block.length > size) chunks.push(...splitText(block, size));
    else current += (current ? '\n\n' : '') + block;
  }
  if (current) chunks.push(current);
  return chunks;
}
async function ingestSource({ file, url, title }, { env = process.env, fetcher = fetchPage, embedder = embed } = {}) {
  let buffer, type, uploadKind, sourceUrl = null, filename = null, detectedTitle;
  if (file) {
    if (url || !Buffer.isBuffer(file.buffer) || file.buffer.length > MAX_BYTES) throw fail('chatbot_source_too_large', 413);
    uploadKind = uploadedFileKind(file);
    if (!uploadKind) throw fail(/\.txt$/i.test(file.originalname || '') ? 'chatbot_invalid_text' : 'chatbot_invalid_pdf');
    buffer = file.buffer;
    type = uploadKind === 'text' ? 'text/plain' : 'application/pdf';
    filename = path.basename(file.originalname || 'document.pdf').slice(0, 255);
  } else {
    const page = await fetcher(url); ({ buffer, type } = page); sourceUrl = page.url;
  }
  let text, pages;
  if (type === 'application/pdf') { const pdf = await extractPdf(buffer); text = pdf.text; pages = pdf.pages; }
  else if (type === 'text/plain') text = uploadKind === 'text' ? uploadedText(buffer) : buffer.toString('utf8');
  else {
    const $ = cheerio.load(buffer.toString('utf8'));
    detectedTitle = $('h1').first().text() || $('title').text();
    const main = $('main,[role="main"]').filter((_, el) => !$(el).parents('main,[role="main"]').length);
    text = plain(main.length ? main.map((_, el) => $.html(el)).get().join('\n') : $.html());
  }
  text = String(text || '').trim();
  if (text.length < (uploadKind === 'text' ? 1 : 80)) throw fail('chatbot_source_no_text');
  if (text.length > MAX_TEXT) throw fail('chatbot_source_too_large', 413);
  const pieces = uploadKind === 'text' ? chunkTextFile(text) : splitText(text);
  if (pieces.length > MAX_SOURCE_CHUNKS) throw fail('chatbot_source_too_large', 413);
  const vectors = await embedder(pieces, 'RETRIEVAL_DOCUMENT', env);
  return { title: plain(title || detectedTitle || filename || new URL(sourceUrl).hostname).slice(0, 200),
    kind: uploadKind || (type === 'application/pdf' ? 'pdf' : 'url'), url: sourceUrl, filename,
    sha256: crypto.createHash('sha256').update(buffer).digest('hex'),
    chunks: pieces.map((content, index) => ({ text: content, embedding: vectors[index] })),
    metadata: { pages: pages || null, characters: text.length, bytes: buffer.length,
      embeddingModel: EMBEDDING_MODEL, embeddingDimensions: 768, fetchedAt: new Date().toISOString() } };
}
const STOP = new Set('what when where how which with from this that have does about there their please can could would should que como donde cuando cual para del los las una unos unas por con mis sus hay quiero saber sobre puedes puedo necesito me the and for are is to en de el la un a y mi do i find encontrar available disponibles algun alguna algunos algunas gracias muchas muchos dieron ultimo ultima recibimos recomendacion recomendaciones listado lista opciones lugares'.split(' '));
// These words describe the catalog or how to search it, rather than a subject.
const CATALOG_WORDS = new Set('community comunitario comunitarios comunitaria comunitarias sitio site website web articles article articulos articulo publicaciones publicacion stories story recurso recursos resource resources help ayuda servicio servicios service services directory directorio trusted confiable confiables busco buscar search looking tiene tienen tienes hay list lists browse read leer ver show get published publicados publicadas any some you your tiene tengan quisiera muestrame dime recomendar recomiendas'.split(' '));
const INGREDIENT_GROUPS = ['fresa fresas frutilla frutillas strawberry strawberries', 'anana ananas pina pinas pineapple pineapples',
  'berenjena berenjenas eggplant eggplants', 'legumbre legumbres lentils lentejas beans frijoles garbanzos chickpeas'];
function ingredientTerms(question) {
  const words = new Set(normalize(question).split(' '));
  return INGREDIENT_GROUPS.flatMap(group => group.split(' ').some(word => words.has(word)) ? group.split(' ') : []);
}
function termsFor(question) {
  const terms = String(question).normalize('NFD').replace(/\p{Diacritic}/gu, '').toLowerCase().match(/[a-z0-9]{3,}/g) || [];
  const groups = ['food comida alimentos alimentacion nutrition nutricion', 'health salud medical medico',
    'distribution distributions distribucion distribuciones reparto repartos despensa calendar calendario upcoming proximas proxima next',
    'resource recursos resources ayuda help', 'diabetes diabetic diabetico', 'children ninos infancia',
    'blood pressure presion hipertension hypertension', 'exercise ejercicio actividad',
    'mental emotional emocional psicologia psicologico psychology counseling terapia therapy',
    'housing vivienda alojamiento shelter refugio', 'clinic clinics clinica clinicas healthcare salud',
    'receta recetas recipe recipes cocinar cooking', 'guardar conservar almacenar storage storing refrigeration refrigerar',
    'fruta frutas fruit fruits', 'verdura verduras vegetable vegetables',
    'parque parques park parks recreation recreacion', 'escuela escuelas school schools educativos educational',
    'guarderia guarderias childcare daycare', 'biblioteca bibliotecas library libraries', 'mayores senior seniors elderly envejecimiento aging', ...INGREDIENT_GROUPS];
  const found = new Set(terms.filter(t => !STOP.has(t)));
  for (const group of groups) { const values = group.split(' '); if (values.some(v => found.has(v))) values.forEach(v => found.add(v)); }
  return [...found].slice(0, 40);
}
function lexical(text, terms) {
  const words = new Set(normalize(text).split(' '));
  return terms.reduce((n, term) => n + (words.has(term) ? 1 : 0), 0) / Math.max(terms.length, 1);
}
function cosine(a, b) {
  if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return 0;
  let dot = 0, aa = 0, bb = 0;
  for (let i = 0; i < a.length; i++) { dot += a[i] * b[i]; aa += a[i] ** 2; bb += b[i] ** 2; }
  return dot / (Math.sqrt(aa * bb) || 1);
}
async function readInternalPages(db, sql, params = []) {
  const rows = [];
  let after = 0;
  while (true) {
    const [page] = await db.query(sql, [...params, after]);
    rows.push(...page);
    if (page.length < 200) break;
    const next = Number(page.at(-1).id);
    if (!Number.isSafeInteger(next) || next <= after) throw fail('chatbot_index_unavailable', 503);
    after = next;
  }
  return rows;
}

async function calendarRows(db, now = new Date(), range) {
  const start = range?.start || new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Los_Angeles', year: 'numeric', month: '2-digit', day: '2-digit' }).format(now);
  const endFilter = range?.end ? ' AND ce.date<?' : '';
  const dates = range?.end ? [start, range.end] : [start];
  const rows = await readInternalPages(db, `SELECT ce.id,ce.location_id,DATE_FORMAT(ce.date,'%Y-%m-%d') date,ce.time,ce.no_distribution,ce.message_en,ce.message_es,
    l.organization,l.community_city,l.address FROM calendar_event ce JOIN location l ON l.id=ce.location_id
    WHERE ce.enabled='Y' AND l.enabled='Y' AND ce.date>=?${endFilter} AND ce.id>? ORDER BY ce.id LIMIT 200`, dates);
  return rows.sort((a, b) => a.date.localeCompare(b.date) || String(a.time).localeCompare(String(b.time)) || a.id - b.id);
}

async function internalContext(db, locale, terms, { includeCalendar = true, includeResources = true, includeArticles = true, location = '' } = {}) {
  const es = locale === 'es';
  const [articles, resources, calendar] = await Promise.all([
    includeArticles ? readInternalPages(db, `SELECT a.id,title_en,title_es,subtitle_en,subtitle_es,content_en,content_es,slug_en,slug_es,
      (SELECT GROUP_CONCAT(CONCAT_WS(' ',c.name_en,c.name_es) SEPARATOR ', ') FROM article_category ac JOIN category c ON c.id=ac.category_id WHERE ac.article_id=a.id) categories,
      (SELECT GROUP_CONCAT(CONCAT_WS(' ',f.name_en,f.name_es) SEPARATOR ', ') FROM article_filter af JOIN filter f ON f.id=af.filter_id WHERE af.article_id=a.id) filters,
      (SELECT GROUP_CONCAT(CONCAT_WS(' ',t.name_en,t.name_es) SEPARATOR ', ') FROM article_tags atg JOIN tags t ON t.id=atg.tag_id WHERE atg.article_id=a.id) tags
      FROM article a WHERE article_status_id=2 AND (publication_date IS NULL OR publication_date<=NOW()) AND a.id>? ORDER BY a.id LIMIT 200`) : [],
    includeResources ? readInternalPages(db, `SELECT r.id,title_english,title_spanish,description_english,description_spanish,
      information_english,information_spanish,address,phone_number,website,rc.name city,
      (SELECT GROUP_CONCAT(CONCAT_WS(' ',f.name_english,f.name_spanish) SEPARATOR ', ') FROM resource_filter_relations rf JOIN resource_filters f ON f.id=rf.filter_id WHERE rf.resource_id=r.id) categories,
      (SELECT GROUP_CONCAT(CONCAT_WS(' ',s.name_english,s.name_spanish) SEPARATOR ', ') FROM resource_service_relations rs JOIN resource_services s ON s.id=rs.service_id WHERE rs.resource_id=r.id) services,
      (SELECT GROUP_CONCAT(CONCAT_WS(' ',p.name_english,p.name_spanish) SEPARATOR ', ') FROM resource_price_relations rp JOIN resource_prices p ON p.id=rp.price_id WHERE rp.resource_id=r.id) prices
      FROM trusted_resources r LEFT JOIN resource_cities rc ON rc.id=r.city_id WHERE is_active=1 AND r.id>? ORDER BY r.id LIMIT 200`) : [],
    includeCalendar ? calendarRows(db) : []
  ]);
  const result = [];
  for (const a of articles) {
    const title = (es ? a.title_es : a.title_en) || a.title_en || a.title_es;
    const metadata = plain([a.title_en, a.title_es, a.subtitle_en, a.subtitle_es, a.categories, a.filters, a.tags].filter(Boolean).join('\n'));
    const text = plain([metadata, es ? (a.content_es || a.content_en) : (a.content_en || a.content_es)].join('\n'));
    const chunks = splitText(text, 1050).map((text, i) => ({ id: `article:${a.id}:${i}`, title,
      url: `/article/${encodeURIComponent((es ? a.slug_es : a.slug_en) || a.slug_en || a.slug_es)}`, text: `${metadata.slice(0, 350)}\n${text}`.slice(0, 1400),
      score: lexical(text, terms) + lexical(metadata, terms) * .5 }));
    result.push(...chunks.sort((a, b) => b.score - a.score).slice(0, 2));
  }
  for (const r of resources) {
    if (!matchesLocation(r.city, r.address, location)) continue;
    const title = (es ? r.title_spanish : r.title_english) || r.title_english || r.title_spanish;
    const metadata = plain([r.title_english, r.title_spanish, r.city, r.address, r.categories, r.services, r.prices].filter(Boolean).join('\n'));
    const text = plain([r.title_english, r.title_spanish,
      r.city, r.address, r.phone_number, r.categories, r.services, r.prices,
      es ? (r.description_spanish || r.description_english) : (r.description_english || r.description_spanish),
      es ? (r.information_spanish || r.information_english) : (r.information_english || r.information_spanish),
      r.website].filter(Boolean).join('\n'));
    const chunks = splitText(text, 1050).map((text, i) => ({ id: `resource:${r.id}:${i}`, title,
      url: `/trusted-resource/${r.id}`, text: `${metadata.slice(0, 349)}\n${text}`, score: lexical(text, terms) + lexical(metadata, terms) * .5 }));
    result.push(...chunks.sort((a, b) => b.score - a.score).slice(0, 2));
  }
  for (const c of calendar) {
    if (!matchesLocation(c.community_city, c.address, location)) continue;
    const title = `${c.organization} · ${c.date}`;
    const text = `${Number(c.no_distribution) === 1 ? 'NO DISTRIBUTION / SIN REPARTO' : 'Food distribution / Distribución de alimentos'}\n${c.date} ${c.time || ''} (America/Los_Angeles)\n${c.organization}\n${c.community_city}\n${c.address}\n${c.message_es || ''}\n${c.message_en || ''}`;
    result.push({ id: `calendar:${c.id}`, title, url: '/calendar', text: text.slice(0, 1400),
      score: lexical(text, terms) + 2 });
  }
  return result;
}
function emptyCatalogReply(route, locale, location) {
  const reply = sectionLinkReply(route, locale);
  const es = locale === 'es';
  let message;
  if (route === 'calendar') {
    message = location
      ? (es ? 'No encontré fechas de distribución próximas publicadas para la ciudad o el código postal que indicaste.' : 'I found no published upcoming distribution dates for the city or ZIP code you provided.')
      : (es ? 'No hay fechas de distribución próximas publicadas en el calendario.' : 'There are no upcoming distribution dates published in the calendar.');
  } else if (route === 'resources') {
    message = location
      ? (es ? 'No encontré recursos del directorio que coincidan con tu búsqueda en la ciudad o el código postal que indicaste.' : 'I found no matching directory resources for the city or ZIP code you provided.')
      : (es ? 'No encontré recursos del directorio que coincidan con tu búsqueda.' : 'I found no directory resources matching your search.');
  } else {
    message = es ? 'No encontré artículos publicados que coincidan con tu búsqueda.' : 'I found no published articles matching your search.';
  }
  return { directAnswer: { ...reply, content: `${message} ${reply.content}` } };
}
async function retrieveContext({ db, question, history = [], locale = 'en', location = '', searchTerms = '', clinicianTerms = '', route, healthFairListing, calendarListing, calendarCountOnly = false, calendarCountCache, env = process.env, embedder = embed, publicFetcher, providerUsage }) {
  if (route === 'health_fairs') return healthFairContext(db, location, locale, healthFairListing);
  const classifiedListing = !calendarListing && !calendarCountOnly && route === 'calendar' && classifiedCalendarListing(question, location);
  calendarListing ||= classifiedListing;
  if (calendarListing && route === 'calendar') {
    if (!calendarListing.explicit && !await knownCalendarPlace(db, calendarListing.place)) return [];
    const rows = await calendarRows(db, new Date(), calendarListing.range);
    const reply = calendarListingReply(calendarListing, rows, locale);
    if (calendarListing.place && !reply.validationSources.length) {
      const evidence = await approvedDistributionEvidence(db, calendarListing.place);
      if (evidence.length) {
        const calendarEvidence = [{...reply.sources[0], text:reply.content}, ...evidence];
        return {calendarEvidence};
      }
    }
    return {directAnswer:reply};
  }
  const count = (!route || route === 'calendar') && calendarCountRequest(question);
  if (count) {
    const scope = resolveCountScope(count, history, location);
    if (scope) {
      // Reuse this message's calendar read after classification. A new
      // message always reads the current published schedule.
      const rows = await (calendarCountCache ? (calendarCountCache.rows ??= calendarRows(db)) : calendarRows(db));
      const reply = calendarCountReply(scope, rows, locale);
      if (reply) return { directAnswer: reply };
    }
    if (!calendarCountOnly) {
      const section = sectionLinkReply('calendar', locale);
      let content = locale === 'es'
        ? '¿Quieres contar las distribuciones de todo el calendario o las de una ciudad o sede en particular?'
        : 'Would you like a count for the full calendar or for a particular city or site?';
      if (scope) content = locale === 'es'
        ? '¿Puedes indicar la ciudad y el nombre de la sede tal como aparecen en el calendario? Necesito identificar el lugar para contar las distribuciones publicadas.'
        : 'Can you give the city and site name as listed in the calendar? I need to identify the location to count its published distributions.';
      return { directAnswer: { ...section, content } };
    }
  }
  if (calendarCountOnly) return [];
  if ((!route || route === 'calendar') && calendarOverview(question) && !location) return { directAnswer: calendarReply(await calendarRows(db), locale) };
  const search = searchQuestion(question, history, location);
  const foodIntent = route ? route === 'cooking' : foodPreparationIntent(search);
  const ingredients = foodIntent ? ingredientTerms(search) : [];
  const locationTerms = new Set(normalize(location).split(' '));
  const wantsCalendar = route ? route === 'calendar' : calendarIntent(search);
  const wantsResources = route ? route === 'resources' : resourceIntent(search);
  const wantsArticles = route ? route === 'articles' : articleIntent(search);
  const catalog = wantsResources || wantsArticles;
  const terms = termsFor(clinicianTerms || search).filter(term => !locationTerms.has(term) && (!foodIntent || !calendarIntent(term))
    && (!catalog || !CATALOG_WORDS.has(term)));
  const internal = route === 'organization'
    ? (await publishedOrganizationSources(locale, publicFetcher)).map(block => ({...block, score:1}))
    : await internalContext(db, locale, terms, {
    includeCalendar: wantsCalendar,
    includeResources: !wantsCalendar && !foodIntent && (!wantsArticles || wantsResources) && route !== 'education',
    includeArticles: !wantsCalendar && (!wantsResources || wantsArticles), location
  });
  // Navigation uses the live Community catalog. Uploaded external references cannot
  // displace resources, articles or current dates when users ask where to find them.
  if (catalog && !terms.length) internal.forEach(c => { c.score = 1; });
  const preferred = internal.filter(c => c.score > 0).sort((a, b) => b.score - a.score);
  const select = candidates => {
    const counts = new Map();
    return candidates.filter(c => {
      const key = c.sourceId || c.id.split(':').slice(0, 2).join(':');
      const count = counts.get(key) || 0; counts.set(key, count + 1);
      return count < (c.sourceId ? 3 : 1);
    }).slice(0, 8).map(({ score, ...safe }) => safe);
  };
  if (wantsCalendar) {
    if (!preferred.length) return emptyCatalogReply('calendar', locale, location);
    return select(preferred);
  }
  if (wantsArticles && !wantsResources) {
    const articles = preferred.filter(c => c.id.startsWith('article:'));
    if (articles.length) return select(articles);
    return emptyCatalogReply('articles', locale, location);
  }
  if (wantsResources) {
    const resources = preferred.filter(c => c.id.startsWith('resource:'));
    if (resources.length) return select([...resources, ...preferred.filter(c => c.id.startsWith('article:'))]);
    return emptyCatalogReply('resources', locale, location);
  }
  const readBatch = after => db.query(`SELECT c.id,c.source_id,c.content,c.embedding,s.title,s.url FROM chatbot_chunk c
    JOIN chatbot_source s ON s.id=c.source_id WHERE s.enabled=1 AND s.status='ready' AND c.id>? ORDER BY c.id LIMIT 500`, [after]);
  let candidates = [], legacyIndex = false;
  try { candidates = await indexedCandidates(db, [...terms, ...termsFor(String(searchTerms).slice(0, 400))].join(' ')); }
  catch (error) { if (error.code !== 'ER_NO_SUCH_TABLE') throw error; legacyIndex = true; }
  let vector;
  if (candidates.length || legacyIndex) {
    try { [vector] = await embedder([search], 'RETRIEVAL_QUERY', env, axios, providerUsage); } catch { /* Lexical retrieval remains available on a temporary embedding outage. */ }
  }
  let external = [];
  const rank = stored => {
    const ranked = stored.map(c => {
      let embedding = c.embedding;
      if (typeof embedding === 'string') { try { embedding = JSON.parse(embedding); } catch { embedding = null; } }
      const semantic = vector ? cosine(vector, embedding) : 0;
      return { id: `source:${c.source_id}:${c.id}`, sourceId: c.source_id, title: c.title,
        url: c.url, text: c.content.slice(0, 1400),
        score: lexical(`${c.title} ${c.content}`, terms) + (semantic >= .45 ? semantic * .8 : 0)
          + (ingredients.length ? lexical(`${c.title} ${c.content}`, ingredients) * 2 : 0) };
    });
    const perSource = new Map();
    external = [...external, ...ranked].sort((a,b) => b.score-a.score).filter(c => {
      const count = perSource.get(c.sourceId) || 0;
      perSource.set(c.sourceId,count+1); return count<3;
    }).slice(0,64);
  };
  if (candidates.length) rank(candidates);
  // A healthy index with no matches must not read every embedding. Bilingual
  // classifier keywords provide recall; unsupported queries can return no context.
  // Only the pre-migration compatibility path scans, with a shared time budget
  // including queueing so concurrent misses cannot accumulate minutes of work.
  else if (legacyIndex) {
    const deadline = Date.now() + 10000;
    await serializedScan(async () => {
      let scanned = 0, after = 0;
      while (scanned < MAX_TOTAL_CHUNKS && Date.now() < deadline) {
        const [stored] = await readBatch(after);
        if (!stored.length) break;
        rank(stored); scanned += stored.length;
        if (stored.length < 500) break;
        after = stored.at(-1).id;
        // Let HTTP requests and import callbacks run between fallback batches.
        await new Promise(resolve => setImmediate(resolve));
      }
    });
  }
  // Reserve room for relevant Community content before supplementing with external evidence.
  const firstParty = select(preferred).slice(0, 4);
  const ids = new Set(firstParty.map(c => c.id));
  return select([...firstParty.map(c => ({ ...c, score: 1 })),
    ...[...internal, ...external].filter(c => c.score > 0 && !ids.has(c.id)).sort((a, b) => b.score - a.score)]);
}

module.exports = { MAX_BYTES, MAX_TEXT, uploadedFileKind, ingestSource, retrieveContext, publicAddress, validateUrl, fetchPage,
  splitText, plain, embed, cosine, termsFor, internalContext, extractPdf, calendarRows };
