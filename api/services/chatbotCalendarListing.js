'use strict';

const { normalize, matchesLocation, calendarIntent } = require('./chatbotNavigation');
const { matchCountPlace } = require('./chatbotCalendarCount');

const MONTHS = [
  ['january', 'enero'], ['february', 'febrero'], ['march', 'marzo'], ['april', 'abril'],
  ['may', 'mayo'], ['june', 'junio'], ['july', 'julio'], ['august', 'agosto'],
  ['september', 'septiembre', 'setiembre'], ['october', 'octubre'], ['november', 'noviembre'], ['december', 'diciembre']
];
const PERIOD = new RegExp('(?:^| )(?:(?:in|on|during|for|en|durante|para) )?(?:(?:el mes de|the month of) )?(today|tomorrow|hoy|manana|' +
  MONTHS.flat().join('|') + ')(?: (?:de )?(20\\d{2}))?(?= |$)');
const SUBJECT = '(?:(?:food |grocery )?(?:distributions?|pickups?)|(?:distribucion(?:es)?|repartos?|entregas?)(?: de (?:alimentos|comida|despensas?))?)';
const INTRO = /^(?:(?:when|where|what time|what day) (?:and (?:where|when) )?(?:will (?:you|there) (?:have|be)|is|are|do you have)|are there|is there|will there be|do you have|what are|show me|list|(?:cuando|donde|a que hora|que dia) (?:y (?:cuando|donde) )?(?:habra|hay|tienen|tendran|es|son|sera|seran|se realiza(?:n)?|se hara(?:n)?)|hay|habra|tienen|muestrame|dime|cuales son|cuando|donde|a que hora|que dia|when|where) /;
const LISTING = new RegExp('^(?:(?:a|an|the|any|next|upcoming|all|una?|las?|los?|algunas?|proxim[oa]s?|todas?) )*' + SUBJECT +
  '(?: (?:dates?|programad[oa]s?|disponibles?))?(?: (?:at|in|for|near|en|de|para) (.+))?$');
const PLACE_FIRST = new RegExp('^(.+) ' + SUBJECT + '$');
const placeName = value => /^(?:[a-z0-9]+ ){0,7}[a-z0-9]+$/.test(value) &&
  !/\b(?:the|a|an|how|what|why|who|which|where|when|write|are|is|do|can|could|i|you|my|me|mi|near|nearby|any|is|some|if|of|in|for|about|next|last|week|weekend|month|tomorrow|today|morning|evening|monday|tuesday|wednesday|thursday|friday|saturday|sunday|and|or|que|como|donde|cuando|hay|para|en|cerca|sobre|con|por|si|dias?|semana|mes|ayer|hoy|manana|lunes|martes|miercoles|jueves|viernes|sabado|domingo|y|o)\b/.test(value);

const localDate = now => new Intl.DateTimeFormat('en-CA', {
  timeZone: 'America/Los_Angeles', year: 'numeric', month: '2-digit', day: '2-digit'
}).format(now);
const isoDay = (year, month, day) => new Date(Date.UTC(year, month - 1, day)).toISOString().slice(0, 10);

function calendarPeriod(period, requestedYear, now) {
  const [year, month, day] = localDate(now).split('-').map(Number);
  if (['today', 'hoy', 'tomorrow', 'manana'].includes(period)) {
    if (requestedYear) return null;
    const offset = ['tomorrow', 'manana'].includes(period) ? 1 : 0;
    const start = isoDay(year, month, day + offset);
    return { start, end: isoDay(year, month, day + offset + 1), label: start };
  }
  const targetMonth = MONTHS.findIndex(names => names.includes(period)) + 1;
  const targetYear = requestedYear ? Number(requestedYear) : year + Number(targetMonth < month);
  const start = isoDay(targetYear, targetMonth, 1);
  return { start, end: isoDay(targetYear, targetMonth + 1, 1), label: start.slice(0, 7) };
}

function calendarListingRequest(question, history = [], now = new Date()) {
  if (!/^[\p{L}\p{M}\d\s.,'’¿?¡!-]+$/u.test(question)) return null;
  let text = normalize(question).replace(/^(?:please|por favor) /, '').replace(/ (?:please|por favor)$/, '')
    .replace(/^(?:en )?donde estan /, 'donde hay ')
    .replace(/^(?:could you tell me|can you tell me|(?:me )?(?:pueden|puedes|podrias|podes) decir(?:me)?|quisiera saber) /, '')
    .replace(/^what ((?:food )?distributions?) (?:are (?:happening|scheduled)|will (?:take place|happen))\b/, '$1')
    .replace(/\b(?:are you|will you be|do you) (?:distribut(?:ing|e)|giv(?:ing|e) (?:out|away)|hand(?:ing)? out) (?:food|groceries)\b/, 'distributions')
    .replace(/^(when|where|what time) (?:can|do) (?:i|we) (?:pick up|collect) (?:food|groceries|produce)\b/, '$1 distributions')
    .replace(/^what time distributions\b/, 'when distributions')
    .replace(/^(cuando|donde|a que hora) (?:puedo|podemos) (?:recoger|retirar) (?:comida|alimentos|despensas)\b/, '$1 distribuciones')
    .replace(/\b(?:reparten|repartiran|distribuyen|distribuiran|entregan|entregaran) (?:comida|alimentos|despensas)\b/, 'distribuciones');
  const period = PERIOD.exec(text);
  const range = period && calendarPeriod(period[1], period[2], now);
  if (range) text = (text.slice(0, period.index) + ' ' + text.slice(period.index + period[0].length)).trim().replace(/ +/g, ' ');
  const query = text.replace(INTRO, '');
  const listing = LISTING.exec(query);
  const lastUser = history.findLast(m => m.role === 'user');
  const previous = lastUser && (lastUser.content || lastUser.text);
  const lastReply = history.at(-1);
  const inCalendar = previous && (calendarIntent(previous) || (lastReply?.role === 'assistant' && (
    lastReply.sources?.some(s => s.id === 'calendar:current') ||
    /^(?:published dates and sites|fechas y sedes publicadas)/.test(normalize(lastReply.content || lastReply.text)))));
  if (listing) {
    const place = (listing[1] || '').replace(/^(?:(?:the )?city of |(?:la )?ciudad de |the )/, '');
    if ((!place && !range) || (place && !placeName(place))) return null;
    return { place, range, explicit: true };
  }
  const reversed = PLACE_FIRST.exec(text);
  if (reversed && placeName(reversed[1])) return { place: reversed[1], range, explicit: true };
  // A date or proper name may stand alone. Keep a follow-up to another topic
  // with that topic, and require an exact published city/site match for a bare name.
  if (previous && !inCalendar) return null;
  const previousRequest = inCalendar && calendarListingRequest(previous, history.slice(0, history.lastIndexOf(lastUser)), now);
  if ((!text || /^(?:what about|how about|and|y|y que tal|que tal)$/.test(text)) && range) {
    return { place: previousRequest?.place || '', range, explicit: true };
  }
  // “And in Perris?” replaces the place, retaining the day or month under discussion.
  if (inCalendar) text = text.replace(/^(?:(?:what about|how about|and|y que tal|que tal|y) )?(?:in |at |en )?/, '');
  if ((inCalendar || text.split(' ').length === 1 || /^[\p{Lu}][\p{L}'’-]*(?: (?:[\p{Lu}][\p{L}'’-]*|de|of|the)){0,7}[?.!]?$/u.test(question.trim()) ||
      /\b(?:school|escuela|highschool)\b/.test(text)) &&
      placeName(text)) return { place: text, range: range || previousRequest?.range || null, explicit: false };
  return null;
}

function calendarListingReply(request, rows, locale) {
  const es = locale === 'es';
  const candidates = /^\d{5}$/.test(request.place)
    ? rows.filter(row => matchesLocation(row.community_city, row.address, request.place))
    : matchCountPlace(rows, { place: request.place })?.rows || [];
  const source = { id: 'calendar:current', title: es ? 'Calendario de distribuciones' : 'Distribution calendar', url: '/calendar' };
  const scope = [request.place, request.range?.label].filter(Boolean).join(', ');
  const label = scope ? ' (' + scope + ')' : '';
  const lines = [candidates.length
    ? (es ? 'Fechas y sedes publicadas, en horario de California' : 'Published dates and sites, California time') + label
    : (es ? 'No encontré distribuciones publicadas para esta búsqueda' : 'I found no published distributions for this search') + label + '.'];
  const validationSources = [];
  // MySQL TEXT holds 65,535 bytes. Preserve room for the disclosure on large schedules.
  let bytes = Buffer.byteLength(lines[0]);
  for (const row of candidates) {
    const cancelled = Number(row.no_distribution) === 1;
    const site = [row.community_city, row.organization].filter(Boolean);
    if (site.length === 2 && normalize(site[0]).includes(normalize(site[1]))) site.pop();
    const line = [row.date, cancelled ? (es ? 'Sin reparto' : 'No distribution') : row.time,
      ...site, row.address].filter(Boolean).join(' · ');
    bytes += Buffer.byteLength(line) + 1;
    if (bytes > 60000) {
      lines.push(es ? 'Consulta el calendario para ver las demás fechas y sedes.' : 'See the calendar for the remaining dates and sites.');
      break;
    }
    lines.push(line);
    validationSources.push({id:'calendar:' + row.id});
  }
  return { content: lines.join('\n'), status: 'complete', sources: [source], validationSources,
    citationIds: validationSources.length ? validationSources.map(s => s.id) : [source.id] };
}

// For phrasing outside the local shortcuts, the classifier has already
// identified a calendar search and verified any location against the user's text.
// Restrict this shortcut to listing vocabulary so quantities, eligibility,
// recurrence and questions about the contents of a pickup retain their own handling.
function classifiedCalendarListing(question, location) {
  const text = normalize(question);
  const place = normalize(location);
  if (place && place === text) return { place, explicit:true };
  const date = PERIOD.exec(text);
  if (!date && (!place || !/\b(?:when|where|which|times?|dates?|sites?|locations?|cuando|donde|sedes?|horarios?|fechas?)\b/.test(text))) return null;
  const range = date && calendarPeriod(date[1], date[2], new Date());
  if (date && !range) return null;
  let rest = date ? (text.slice(0, date.index) + ' ' + text.slice(date.index + date[0].length)).trim() : text;
  if (place) rest = (' ' + rest + ' ').replace(' ' + place + ' ', ' ').trim();
  const scheduleWords = /\b(?:what|which|when|where|are|is|am|i|we|you|can|could|do|does|to|go|get|pick|up|at|the|be|will|in|on|for|us|my|there|any|all|of|and|places?|locations?|sites?|venues?|hours?|times?|days?|dates?|scheduled|take|taking|place|available|holding|held|happening|offering|giving|handing|out|free|fresh|food|groceries|produce|distributions?|distribute|distributing|pickups?|please|list|show|me|que|cuales|cual|cuando|donde|a|en|de|del|el|los|la|las|se|va|van|es|son|estan|estaran|sera|seran|hay|habra|puedo|podemos|ir|buscar|recoger|recibir|entregar|entregando|repartir|repartiendo|reparten|realizan|realizaran|hacen|haran|alimentos|comida|gratis|entregas?|distribucion(?:es)?|repartos?|sedes?|sitios?|lugares?|ubicaciones?|fechas?|horarios?|programad[ao]s?|disponibles?|todas?|todos?|y|por|favor)\b/g;
  return rest.replace(scheduleWords, '').trim() ? null : { place, range, explicit:true };
}

async function knownCalendarPlace(db, place) {
  const tokens = place.split(' ');
  const keyword = tokens.find(word => !['saint', 'st', 'highschool', 'high', 'school', 'the'].includes(word)) || tokens[0];
  const like = '%' + keyword + '%';
  const [locations] = await db.query(`SELECT id AS location_id, community_city, organization, address FROM location
    WHERE enabled='Y' AND (community_city LIKE ? OR organization LIKE ? OR address LIKE ?)`, [like, like, like]);
  return /^\d{5}$/.test(place) ? locations.some(row => matchesLocation(row.community_city, row.address, place))
    : Boolean(matchCountPlace(locations, {place}));
}

async function approvedDistributionEvidence(db, place) {
  let rows;
  try {
    [rows] = await db.query(`SELECT c.id,c.source_id,c.content,s.title,s.url FROM chatbot_search i
      JOIN chatbot_chunk c ON c.id=i.chunk_id JOIN chatbot_source s ON s.id=c.source_id
      WHERE s.enabled=1 AND s.status='ready' AND MATCH(i.document) AGAINST (? IN NATURAL LANGUAGE MODE)
      ORDER BY MATCH(i.document) AGAINST (? IN NATURAL LANGUAGE MODE) DESC,i.chunk_id LIMIT 64`, [place, place]);
  } catch (error) {
    if (error.code !== 'ER_NO_SUCH_TABLE') throw error;
    const like = '%' + place + '%';
    [rows] = await db.query(`SELECT c.id,c.source_id,c.content,s.title,s.url FROM chatbot_chunk c
      JOIN chatbot_source s ON s.id=c.source_id WHERE s.enabled=1 AND s.status='ready'
      AND (s.title LIKE ? OR c.content LIKE ?) ORDER BY c.id LIMIT 64`, [like, like]);
  }
  const sources = [];
  const food = /\b(?:food (?:distributions?|pantr(?:y|ies)|pickups?|giveaways?)|(?:distribucion(?:es)?|repartos?|entregas?|despensas?) de (?:comida|alimentos)|(?:give out|distribute|reparten|entregan) (?:groceries|food|comida|alimentos))\b/;
  for (const row of rows) {
    const text = String(row.content || '').slice(0, 1250);
    const normalized = ' ' + normalize(row.title + ' ' + text) + ' ';
    const at = normalized.indexOf(' ' + place + ' ');
    if (at < 0 || !food.test(normalized.slice(Math.max(0, at - 250), at + place.length + 250))) continue;
    sources.push({id:'source:' + row.source_id + ':' + row.id, title:row.title, url:row.url, text});
    if (sources.length === 4) break;
  }
  return sources;
}

module.exports = { calendarListingRequest, classifiedCalendarListing, calendarListingReply, knownCalendarPlace, approvedDistributionEvidence };
