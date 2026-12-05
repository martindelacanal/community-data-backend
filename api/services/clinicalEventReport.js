'use strict';
const {collectMedicalDocumentation, addMedicalSections} = require('./clinicalMedicalReport');

const ZIP_CODES = ['92220','92223','92230','92320','92404','92507','92544','92543','92545','92551','92553','92555','92557','92567','92570','92583'];
const SCREENINGS = [
  ['screen_abnormal_bp', 'Blood pressure', 'Presión arterial'],
  ['screen_abnormal_glucose', 'Blood glucose', 'Glucemia'],
  ['screen_abnormal_pulse', 'Pulse', 'Pulso'],
  ['screen_abnormal_spo2', 'Oxygen saturation', 'Saturación de oxígeno']
];
const hasAnswer = value => value !== undefined && value !== null && value !== '';
const DENTAL_PROCEDURES = [
  {status:'dental_extractions_performed', count:'dental_extractions_count', en:'Extractions', es:'Extracciones', unit:'procedures'},
  {status:'dental_fillings_performed', count:'dental_fillings_count', en:'Fillings', es:'Obturaciones', unit:'procedures'},
  {status:'dental_xrays_performed', count:'dental_xrays_count', en:'Dental X-rays', es:'Radiografías dentales', unit:'images'}
];

function demographicAge(birth, start) {
  if (!birth || !start || birth > start) return null;
  const years = Number(start.slice(0,4)) - Number(birth.slice(0,4)) - Number(start.slice(5,10) < birth.slice(5,10));
  if (!Number.isInteger(years) || years < 0) return null;
  if (years <= 16) return '0–16';
  if (years <= 35) return '17–35';
  if (years <= 50) return '36–50';
  if (years <= 100) return '51–100';
  return '101+';
}

function zipFor(fields) {
  if (ZIP_CODES.includes(fields.report_zip)) return fields.report_zip;
  if (fields.report_zip !== 'other') return null;
  return /^\d{5}$/.test(fields.report_zip_other || '') ? fields.report_zip_other : 'other';
}

function anyFlag(answers) {
  if (answers.includes('yes')) return 'yes';
  if (answers.every(value => value === 'no')) return 'no';
  return undefined;
}

// The SQL supplies only the latest leaf of each amendment chain, in chronological order.
// Repeated visits contribute the most recent explicit answer for each field, including unknown.
// Count fields describe cumulative activity for one person at the event.
function collectPatients(rows, specialty) {
  const patients = new Map();
  const medical = specialty === 'general' || specialty === 'clearance';
  for (const row of rows) {
    let patient = patients.get(row.patient_id);
    if (!patient) {
      patient = { dob: row.dob, sex: row.sex, stand: {}, clearance: {}, seen: false };
      if (medical) {
        patient.forms = new Set();
        patient.documented = new Set();
      }
      patients.set(row.patient_id, patient);
    }
    const stand = row.specialty === specialty;
    if (stand) patient.seen = true;
    const data = typeof row.data === 'string' ? JSON.parse(row.data) : row.data;
    if (medical && stand) collectMedicalDocumentation(patient, data || {});
    const fields = data?.template_version === 2 ? data.template_fields : data;
    const target = stand ? patient.stand : patient.clearance;
    for (const [key,value] of Object.entries(fields || {})) {
      if (hasAnswer(value)) target[key] = value;
    }
    // Keep the ZIP selection and its associated detail from the same form.
    if (hasAnswer(fields?.report_zip)) target.report_zip_other = fields.report_zip_other;
    // Each procedure response is one event-to-date observation, with an optional count.
    if (stand && specialty === 'dental') for (const {status, count} of DENTAL_PROCEDURES) {
      if (hasAnswer(fields?.[status]) || hasAnswer(fields?.[count])) {
        target[status] = fields[status];
        target[count] = fields[count];
      }
    }
  }
  return [...patients.values()].filter(patient => patient.seen);
}

function buildEventReport(event, specialty, rows, includeClearance) {
  const patients = collectPatients(rows, specialty);
  const total = patients.length;
  const sections = [];
  function group(en, es) {
    const section = { en, es, rows: [] };
    sections.push(section);
    return section.rows;
  }
  function metric(section, en, es, read, unit='patients') {
    let count=0, known=0;
    for (const patient of patients) {
      const value=read(patient);
      if (value === undefined || value === null) continue;
      count += Number(value);
      known++;
    }
    section.push({en, es, count, known, unit});
  }
  const categoric = (answer, expected) => hasAnswer(answer) && answer !== 'unknown' ? answer === expected : undefined;
  const yes = answer => answer === 'yes' ? true : answer === 'no' ? false : undefined;
  const quantity = value => Number.isInteger(value) && value >= 0 ? value : undefined;
  const categories = (section, entries, read) => {
    for (const [value,en,es] of entries) metric(section,en,es,p=>categoric(read(p),value));
    metric(section,'Not reported','Sin informar',p=>!hasAnswer(read(p)) || read(p)==='unknown');
  };
  const age=group('Age at event start','Edad al inicio del evento');
  categories(age,['0–16','17–35','36–50','51–100','101+'].map(key=>[key,key,key]),p=>demographicAge(p.dob,event.start_date));
  const report = { event_name:event.name, start_date:event.start_date, end_date:event.end_date, specialty, total_patients:total, includes_clearance:includeClearance, sections };
  function addSex() {
    const sex=group('Sex recorded in the fictional profile','Sexo registrado en la ficha ficticia');
    categories(sex,[['Female','Female','Femenino'],['Male','Male','Masculino']],p=>['Female','Male'].includes(p.sex)?p.sex:undefined);
  }
  function addScreening() {
    const screens=group('Abnormal screening results','Resultados de control anormales');
    const screening=(p,key)=>specialty === 'general' ? p.clearance[key] : p.stand[key] ?? (includeClearance ? p.clearance[key] : undefined);
    metric(screens,'Any abnormal screening result','Al menos un resultado anormal',p=>yes(anyFlag(SCREENINGS.map(([key])=>screening(p,key)))));
    for (const [key,en,es] of SCREENINGS) metric(screens,en,es,p=>yes(screening(p,key)));
  }
  if (specialty === 'general' || specialty === 'clearance') {
    addSex();
    addMedicalSections(specialty, {group, metric, categories, yes});
    if (specialty === 'clearance' || includeClearance) addScreening();
    return report;
  }

  const zip=group('Fictional ZIP codes','Códigos ZIP ficticios');
  for (const code of ZIP_CODES) metric(zip,code,code,p=>categoric(zipFor(p.stand),code));
  metric(zip,'Other ZIPs (subtotal)','Otros ZIP (subtotal)',p=>{const key=zipFor(p.stand);return key ? !ZIP_CODES.includes(key) : undefined;});
  for (const code of [...new Set(patients.map(p=>zipFor(p.stand)).filter(code=>code && code!=='other' && !ZIP_CODES.includes(code)))].sort()) {
    metric(zip,'Other · '+code,'Otro · '+code,p=>categoric(zipFor(p.stand),code));
  }
  metric(zip,'Other ZIP unspecified','Otro ZIP sin especificar',p=>categoric(zipFor(p.stand),'other'));
  metric(zip,'Not reported','Sin informar',p=>!zipFor(p.stand));

  addSex();
  const ethnicity=group('Self-reported ethnicity','Etnia declarada');
  categories(ethnicity,[['hispanic','Hispanic','Hispana'],['black','Black or African American','Negra o afroamericana'],['white','White','Blanca'],['other','Other','Otra']],p=>p.stand.report_ethnicity);

  addScreening();

  const conditions=group('Reported or identified conditions','Afecciones informadas o identificadas');
  const dental=specialty==='dental';
  const diagnoses=[
    [dental?'dental_diabetes':'condition_diabetes','Diabetes','Diabetes'],
    [dental?'dental_hypertension':'condition_hypertension','Hypertension','Hipertensión'],
    ...(!dental ? [
      ['condition_glaucoma','Glaucoma','Glaucoma'],['condition_cataracts','Cataracts','Cataratas'],
      ['condition_retinal','Retinal disease','Patología de retina']
    ] : []),
    ['condition_other','Other documented condition','Otra afección documentada']
  ];
  const condition=(p,key)=>key==='condition_other' && !hasAnswer(p.stand[key]) && String(p.stand.condition_other_detail || '').trim() ? 'yes' : p.stand[key];
  metric(conditions,'Any documented condition','Al menos una afección documentada',p=>yes(anyFlag(diagnoses.map(([key])=>condition(p,key)))));
  for (const [key,en,es] of diagnoses) metric(conditions,en,es,p=>yes(condition(p,key)));

  const services=group(dental?'Dental services':'Vision services',dental?'Servicios dentales':'Servicios de visión');
  if (dental) {
    for (const [key,en,es] of [
      ['dental_preventive_cleaning','Preventive cleaning','Limpieza preventiva'],
      ['dental_general_treatment','General dental treatment','Tratamiento dental general'],
      ['dental_not_treated','No on-site treatment (declined or referred)','Sin tratamiento en el lugar (rechazo o derivación)']
    ]) metric(services,en,es,p=>yes(p.stand[key]));
    for (const {status, count, en, es, unit} of DENTAL_PROCEDURES) {
      function outcome(patient) {
        const recorded = patient.stand[status];
        if (hasAnswer(recorded)) return recorded;
        const n = quantity(patient.stand[count]);
        if (n !== undefined) return n > 0 ? 'yes' : 'no';
      }
      metric(services,'Patients · '+en,'Pacientes · '+es,p=>yes(outcome(p)));
      metric(services,en+' · No',es+' · No',p=>categoric(outcome(p),'no'));
      metric(services,en+' · Unknown',es+' · Desconocido',p=>{const answer=outcome(p);return answer===undefined?undefined:answer==='unknown';});
      metric(services,en+' · Not recorded',es+' · Sin registrar',p=>outcome(p)===undefined);
      metric(services,en,es,p=>quantity(p.stand[count]),unit);
    }
  } else {
    const exam=group('Previous eye examination','Examen de la vista anterior');
    categories(exam,[['never','Never had an exam','Nunca se hizo un examen'],['over_5','More than five years ago','Hace más de cinco años'],['within_5','Within the last five years','En los últimos cinco años']],p=>p.stand.vision_exam_history);
    const referralFields=[['vision_referral_retinal','Retinal disease','Patología de retina'],['vision_referral_diabetes','Diabetes','Diabetes'],['vision_referral_cataracts','Cataracts','Cataratas'],['vision_referral_glaucoma','Glaucoma','Glaucoma']];
    metric(services,'Referred for continued care','Derivación para continuar la atención',p=>{
      if (referralFields.some(([key])=>p.stand[key]==='yes')) return true;
      return yes(p.stand.vision_referred);
    });
    const referrals=group('Recorded reasons for referral','Motivos de derivación registrados');
    for (const [key,en,es] of referralFields) metric(referrals,en,es,p=>yes(p.stand[key]));
    const pairs=[['vision_pairs_single','Single vision','Monofocales'],['vision_pairs_bifocal','Bifocal','Bifocales'],['vision_pairs_progressive','Progressive','Progresivos']];
    for (const [key,en,es] of pairs) metric(services,en,es,p=>quantity(p.stand[key]),'pairs');
    // Report all explicitly ordered pairs even when one type is missing; coverage shows patients with any pair count.
    metric(services,'Total documented pairs ordered','Total de pares pedidos documentados',p=>{
      const counts=pairs.map(([key])=>quantity(p.stand[key])).filter(n=>n!==undefined);
      return counts.length ? counts.reduce((a,b)=>a+b,0) : undefined;
    },'pairs');
  }
  return report;
}

async function eventReportRows(db, eventId, specialty, includeClearance) {
  const [rows] = await db.query(`SELECT r.patient_id, r.specialty, r.data, DATE_FORMAT(p.date_of_birth,'%Y-%m-%d') dob, p.sex
    FROM clinical_sandbox_record r
    JOIN clinical_sandbox_patient p ON p.id=r.patient_id AND p.event_id=r.event_id
    WHERE r.event_id=? AND p.is_synthetic=1 AND p.deleted_at IS NULL
      AND r.specialty IN (?) AND r.status IN ('draft','final')
      AND NOT EXISTS (SELECT 1 FROM clinical_sandbox_record amendment
        WHERE amendment.event_id=r.event_id AND amendment.patient_id=r.patient_id AND amendment.specialty=r.specialty
          AND amendment.supersedes_record_id=r.id)
      AND EXISTS (SELECT 1 FROM clinical_sandbox_record stand WHERE stand.event_id=r.event_id
        AND stand.patient_id=r.patient_id AND stand.specialty=?)
    ORDER BY r.created_at, r.id`,
    [eventId,includeClearance?[specialty,'clearance']:[specialty],specialty]);
  return rows;
}
module.exports={buildEventReport,eventReportRows};
