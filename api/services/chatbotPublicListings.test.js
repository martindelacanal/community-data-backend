'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const {createChatbotService, safeSource} = require('./chatbot');
const {retrieveContext} = require('./chatbotKnowledge');
const {healthFairRequest, asksAboutProduceTotal, asksAboutWeeklyProduce, impactReply,
  publishedOrganizationSources, isPublishedOrganizationCitation} = require('./chatbotPublicListings');
const {calendarListingRequest, classifiedCalendarListing} = require('./chatbotCalendarListing');

const localEvening = new Date('2026-11-01T02:30:00Z'); // October 31, Los Angeles.
const november = [
  {id:1,date:'2026-11-01',time:'09:00',community_city:'Hemet: Community Hall',organization:'Community Hall',address:'10 Main St'},
  {id:2,date:'2026-11-01',time:'11:00',community_city:'Perris: Food Hub',address:'20 Main St'},
  {id:3,date:'2026-11-01',time:'14:00',community_city:'San Bernardino: Sierra High School',address:'30 Main St'},
  {id:4,date:'2026-11-10',no_distribution:1,community_city:'Hemet: Community Hall',address:'10 Main St'},
  {id:5,date:'2026-12-01',community_city:'Testville: Hemet Club',address:'Hemet Avenue'}
];
function listingFixture(rows = november, evidence = []) {
  const calls = [];
  return { calls, async query(sql, params) {
    calls.push({sql,params});
    if (sql.includes('FROM location')) return [rows];
    if (sql.includes('FROM chatbot_search')) return [evidence];
    assert.match(sql,/ce.enabled='Y' AND l.enabled='Y'/);
    return [rows.filter(row => row.id > params.at(-1) && row.date >= params[0] && (params.length < 3 || row.date < params[1]))];
  }};
}
const listed = (question, db, extra = {}) => retrieveContext({ db, question, route:'calendar',
  calendarListing:calendarListingRequest(question, extra.history, localEvening), ...extra });

test('calendar filters bilingual city, venue, day and month lookups against the full live schedule', async () => {
  const db = listingFixture();
  for (const q of ['Where are the food distributions tomorrow?', '¿Dónde están las distribuciones mañana?',
    '¿Dónde hay distribuciones mañana?', '¿Dónde entregan comida mañana?', '¿Mañana dónde reparten comida?',
    'What are the distributions tomorrow?', 'What food distributions are happening tomorrow?', 'What time is the distribution tomorrow?', 'tomorrow', 'mañana']) {
    const {directAnswer} = await listed(q, db);
    assert.deepEqual(directAnswer.citationIds,['calendar:1','calendar:2','calendar:3'],q);
    for (const site of ['Community Hall','Food Hub','Sierra High School']) assert.ok(directAnswer.content.includes(site),q);
    assert.match(directAnswer.content,/2026-11-01/);
    assert.doesNotMatch(directAnswer.content,/Hemet Avenue/);
    assert.equal(directAnswer.sources[0].url,'/calendar');
  }
  for (const q of ['Are there distributions tomorrow in Hemet?', 'Will there be a food distribution tomorrow in Hemet?',
    'When is the next food distribution in Hemet tomorrow?', 'Are you distributing food in Hemet tomorrow?',
    '¿Me pueden decir cuándo hay distribución de alimentos en Hemet mañana?']) {
    assert.deepEqual((await listed(q,db)).directAnswer.citationIds,['calendar:1'],q);
  }
  for (const q of ['November', 'noviembre', 'distribuciones en noviembre']) {
    const {directAnswer} = await listed(q,db);
    assert.deepEqual(directAnswer.citationIds,['calendar:1','calendar:2','calendar:3','calendar:4']);
    assert.match(directAnswer.content,/No distribution/);
    assert.doesNotMatch(directAnswer.content,/2026-12/);
  }
  const history = [{role:'user',content:'Hemet Distributions'},{role:'assistant',content:'Published dates and sites, California time'}];
  assert.deepEqual((await listed('What about November?',db,{history})).directAnswer.citationIds,['calendar:1','calendar:4']);
  const liveDay = calendarListingRequest('tomorrow').range.start;
  const sites = Array.from({length:12},(_,i)=>({id:i+1,date:liveDay,community_city:'Perris: Site ' + (i+1)}));
  const classified = await retrieveContext({db:listingFixture(sites),question:'Which sites will be handing out groceries tomorrow in Perris?',
    route:'calendar',location:'Perris'});
  assert.equal(classified.directAnswer.validationSources.length,12);
  assert.match(classified.directAnswer.content,/Perris: Site 12/);
  for (const q of ['When will you have a distribution in Hemet?', 'Hemet Distributions', 'Hemet', 'Perris',
    'Sierra High School', 'What time is the distribution at Sierra High School?']) {
    const request = calendarListingRequest(q, [], localEvening);
    assert.ok(request?.place,q);
    const liveDb = listingFixture(november.map(row=>({...row,date:'2099-03-01'})));
    const answer = (await retrieveContext({db:liveDb,question:q,route:'calendar',calendarListing:request})).directAnswer;
    assert.ok(answer.content.includes('2099-03-01'),q);
    assert.ok(!answer.content.includes('Hemet Avenue'),q);
  }
});

test('checks named distribution evidence and avoids reading the whole schedule for unrelated bare words', async () => {
  const db = listingFixture([], [
    {id:71,source_id:'one',title:'Health centre in Hemet',content:'Hemet. Clinic appointments and vaccines.'},
    {id:72,source_id:'two',title:'Public food distribution',content:'Hemet food distribution. Published site: 10 Main Street.'},
    {id:73,source_id:'three',title:'Food distribution',content:'Other City, 15 Second Street.'}
  ]);
  const evidence = (await listed('Hemet Distributions',db)).calendarEvidence;
  assert.deepEqual(evidence.map(s=>s.id),['calendar:current','source:two:72']);
  assert.match(evidence[1].text,/10 Main Street/);
  const generic = listingFixture();
  assert.deepEqual(await listed('diabetes', generic),[]);
  assert.ok(generic.calls.every(c=>!c.sql.includes('calendar_event')));
  const empty = (await listed('Will there be a distribution in Unknownville?',listingFixture([]))).directAnswer;
  assert.match(empty.content,/no published distributions/i);
  assert.equal(empty.sources[0].url,'/calendar');
  assert.equal(calendarListingRequest('tomorrow',[{role:'user',content:'How do I register for a health fair?'}],localEvening),null);
});

test('calendar follow-ups can change the city or site while preserving the requested day', async () => {
  const db = listingFixture();
  const history = [{role:'user',content:'Where are the distributions tomorrow?'},
    {role:'assistant',content:'Published dates and sites, California time'}];
  for (const [question, id] of [['And in Hemet?',1], ['¿Y en Perris?',2], ['What about Sierra High School?',3], ['Hemet',1]]) {
    const {directAnswer} = await listed(question,db,{history});
    assert.deepEqual(directAnswer.citationIds, ['calendar:' + id],question);
  }
  const next = [...history, {role:'user',content:'What about Hemet?'}, {role:'assistant',content:'Published dates and sites, California time'}];
  assert.deepEqual((await listed('And November?',db,{history:next})).directAnswer.citationIds, ['calendar:1','calendar:4']);
  const clinic = [{role:'user',content:'Find clinics tomorrow'}, {role:'assistant',content:'Which city or ZIP code?'}];
  assert.equal(calendarListingRequest('What about Perris?', clinic, localEvening), null);
});

test('conversational schedule questions about a city or venue return every matching pickup', async () => {
  const sites = Array.from({length:12},(_,i)=>({id:i+1,date:'2099-01-01',community_city:'Perris: Site ' + (i+1)}));
  const db = listingFixture([...sites, {id:13,date:'2099-01-01',community_city:'Hemet: Sierra High School'},
    {id:14,date:'2099-01-01',community_city:'El Monte: Food Hub'}]);
  const ask = question => createChatbotService({env:{}}).answer({question, retrieve:args => retrieveContext({...args, db})});
  for (const question of ['When can I pick up groceries in Perris?', '¿Cuándo puedo recoger alimentos en Perris?']) {
    const reply = await ask(question);
    assert.equal(reply.validationSources.length,12,question);
    assert.match(reply.content,/Perris: Site 12/);
    assert.doesNotMatch(reply.content,/Hemet/);
  }
  assert.deepEqual((await ask('What time are you distributing food at Sierra High School?')).citationIds,['calendar:13']);
  assert.deepEqual((await ask('¿Cuándo hay repartos en El Monte?')).citationIds,['calendar:14']);
  for (const question of ['Which sites will be handing out groceries in Perris?', '¿En qué fechas van a repartir comida en Perris?']) {
    const {directAnswer} = await retrieveContext({db,question,route:'calendar',location:'Perris'});
    assert.equal(directAnswer.validationSources.length,12,question);
  }
  for (const question of ['Where do I register for pickups in Perris?', 'How much food is available in Perris?',
    'Which sites have vegetarian boxes in Perris?', 'What dates are available on weekends in Perris?']) {
    assert.equal(classifiedCalendarListing(question,'Perris'),null,question);
  }
});

const example = {id:71, slug:'sample-fair', name_es:'Feria de salud', name_en:'Health fair',
  start_date:'2099-12-10', end_date:'2099-12-12', timezone:'America/Los_Angeles', community_city:'Example City: Hall',
  address:'123 Example St, 00000', internal_note:'private'};
function published(rows) {
  return {query:async sql=>{
    for (const flag of ['enabled','landing_enabled','public_home_visible']) assert.ok(sql.includes("he."+flag+" = 'Y'"));
    return [rows];
  }};
}
test('basic health fair lookups use current public events in the requested city without Google', async ()=>{
  const db = published([example,{...example,id:72,slug:'old',end_date:'2000-01-01'}]);
  const service = createChatbotService({env:{}});
  const retrieve = args=>retrieveContext({...args,db});
  for (const question of ['¿Cuál es la próxima feria de salud de Bienestar Community?', 'Health fairs in Example City', 'Example City Health Fair', 'Health events in 00000']) {
    const answer = await service.answer({question, retrieve});
    assert.equal(answer.model,null);
    assert.deepEqual(answer.sources.map(s=>s.url),['/health-event/sample-fair']);
    assert.match(answer.content,/2099-12-10/);
  }
  const empty = await service.answer({question:'Any health fairs in Elsewhere?',retrieve});
  assert.deepEqual(empty.sources.map(s=>s.url),['/home']);
  assert.match(empty.content,/no health fair/i);
  const nearby = await service.answer({question:'Health fairs near me',retrieve:()=>assert.fail('No city provided')});
  assert.match(nearby.content,/city|ZIP/i);
});
test('qualified health fair searches give the generator only public event fields', async ()=>{
  for (const question of ['Health fairs in November', 'How can I organize a health fair?', 'What is a health fair?', 'Find a medical clinic']) {
    assert.equal(healthFairRequest(question),null,question);
  }
  const passages = await retrieveContext({db:published([example]),question:'What address is the event at?',route:'health_fairs',locale:'en'});
  assert.equal(safeSource(passages[0]).url,'/health-event/sample-fair');
  assert.match(passages[0].text,/123 Example St/);
  assert.doesNotMatch(passages[0].text,/private|internal_note/);
});
test('cumulative food figures stay separate from weekly, personal and third-party figures', async ()=>{
  for (const q of ['How many pounds of food has Bienestar Community distributed historically?', '¿Cuántas libras de alimentos ha distribuido Bienestar?']) {
    assert.ok(asksAboutProduceTotal(q));
  }
  const weekly = 'How many pounds of produce does Bienestar distribute each week?';
  assert.equal(asksAboutWeeklyProduce(weekly),true);
  for (const q of [weekly,'How many pounds of food does my family get?', 'How many pounds of food has Another Organization distributed?', 'How many pounds of produce distributed in 2024?']) assert.equal(asksAboutProduceTotal(q),false,q);
  const source = await impactReply('en',{fetcher:async url=>{
    assert.equal(url,'https://bienestarcommunity.org/assets/i18n/en.json');
    return {ok:true,json:async()=>({who_we_are_our_story_highlight:'We have distributed 12,345 pounds of food.'})};
  }});
  assert.match(source.content,/12,345/);
  assert.equal(source.sources[0].url,'/who-we-are');
  const unavailable = await impactReply('es',{fetcher:async()=>{throw Error('offline');}});
  assert.equal(unavailable.sources[0].url,'/who-we-are');
  assert.doesNotMatch(unavailable.content,/\d/);
  const answer = await createChatbotService({env:{}}).answer({question:weekly});
  assert.equal(answer.model,null);
  assert.match(answer.content,/per week/);
  assert.doesNotMatch(answer.content,/\d/);
});

test('both classifiers ground organizational questions in the published language and approved library', async () => {
  const libraryId = 'aa125f51-ba38-4412-a45e-73b8e39dc88e';
  const libraryRow = {id:14,source_id:libraryId,title:'Bienestar partnership notes',content:'Bienestar partners with area farms.', embedding:null};
  for (const [language, question, decisions] of [
    ['en','How did Bienestar get started?',true], ['es','¿Cómo comenzó la organización Bienestar?',false]
  ]) {
    const story = language === 'en' ? 'Our story began with local volunteers.' : 'La organización comenzó con voluntarios locales.';
    const publicFetcher = async url => {
      assert.equal(url,'https://bienestarcommunity.org/assets/i18n/'+language+'.json');
      return {ok:true,json:async()=>({who_we_are_our_story_p1:story,who_we_are_our_story_p2:'Community history.',
        who_we_are_our_story_p3:'Volunteer work.',who_we_are_our_story_p4:'Goals.',who_we_are_volunteers_description:'Community partners.',
        who_we_are_our_story_highlight:'Milestone.',admin_screen:'EXCLUDED',who_we_are_stories_error:'EXCLUDED'})};
    };
    const db = {query:async (sql, params) => {
      assert.match(sql,/s\.enabled=1 AND s\.status='ready'/);
      if (sql.includes('FROM chatbot_search')) {
        assert.match(params[0],/bienestar/);
        return [[{chunk_id:libraryRow.id,source_id:libraryId}]];
      }
      assert.match(sql,/c.id IN \(\?\)/);
      return [[libraryRow]];
    }};
    const generated = data => ({data:{candidates:[{finishReason:'STOP',content:{parts:[{text:JSON.stringify(data)}]}}]}});
    const http = {post:async (url,body) => {
      if (url.endsWith('/decisions')) {
        assert.ok(body.questions.source.criteria.organization);
        const choice = value => ({type:'choice',choice:value,confidence:.99});
        return {data:{answers:{policy:choice('allowed'),source:choice('organization'),language:choice(language),locality:choice('none')}}};
      }
      const input = JSON.parse(body.contents[0].parts[0].text);
      if (!input.SOURCE_DATA) return generated({allowed:true,medicalEmergency:false,language,organizationInfo:true,
        location:'',searchTerms:'bienestar partnership historia',doctorSearch:'none'});
      const sources = input.SOURCE_DATA;
      assert.deepEqual(sources.slice(0,4).map(source => source.url),Array(4).fill('/who-we-are'));
      assert.ok(sources[0].text.includes(story));
      assert.match(sources[1].text,/Volunteer work/);
      assert.match(sources[2].text,/Goals/);
      assert.match(sources[3].text,/Milestone/);
      assert.doesNotMatch(JSON.stringify(sources),/EXCLUDED/);
      assert.equal(sources[4].id,'source:'+libraryId+':14');
      return generated({allowed:true,answer:story,citationIds:[sources[0].id,sources[4].id]});
    }};
    const service = createChatbotService({env:{GEMINI_API_KEY:'test-only',CHATBOT_DECISIONS_ENABLED:String(decisions)},http});
    const reply = await service.answer({question,retrieve:args => {
      assert.equal(args.route,'organization');
      return retrieveContext({...args,db,publicFetcher,embedder:async()=>[[]]});
    }});
    assert.equal(reply.content,story);
    assert.equal(reply.locale,language);
    assert.deepEqual(reply.sources.map(source=>source.id),['site-help:about','source:'+libraryId+':14']);
    assert.ok(isPublishedOrganizationCitation(reply.sources[0]));
  }
});

test('unpublished fields, malformed public text and unofficial page destinations cannot become organization evidence', async () => {
  const publicFetcher = async () => ({ok:true,json:async()=>({who_we_are_our_story_p1:'<script>test</script>',
    who_we_are_our_story_p2:42,who_we_are_our_story_p3:'https://example.org',who_we_are_our_story_p4:'x'.repeat(901),
    unknown_page_key:'Not an approved paragraph.'})});
  assert.deepEqual(await publishedOrganizationSources('es',publicFetcher),[]);
  assert.deepEqual(await publishedOrganizationSources('en',async()=>{throw Error('offline')}),[]);
  assert.equal(isPublishedOrganizationCitation({id:'organization:goals',url:'/admin'}),false);
  assert.equal(isPublishedOrganizationCitation({id:'unknown',url:'/who-we-are'}),false);
});
