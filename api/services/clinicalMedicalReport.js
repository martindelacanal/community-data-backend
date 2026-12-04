'use strict';

// These are documentation indicators, not interpretations of the recorded values.
const vitalFields = [
  ['pulse_bpm', 'pulse', 'Pulse', 'Pulso'],
  ['respiratory_rate_per_min', 'respiration', 'Respiratory rate', 'Frecuencia respiratoria'],
  ['oxygen_saturation_pct', 'oxygen_saturation', 'Oxygen saturation', 'Saturación de oxígeno'],
  ['temperature_celsius', 'temperature', 'Temperature', 'Temperatura'],
  ['weight_kg', 'weight', 'Weight', 'Peso'],
  ['height_cm', 'height', 'Height', 'Estatura'],
  ['glucose_mg_dl', null, 'Blood glucose', 'Glucemia']
];
const noteFields = [
  ['complaint', 'soap_subjective', 'Reason for visit / subjective history', 'Motivo de consulta / historia subjetiva'],
  ['findings', 'soap_objective', 'Findings / objective examination', 'Hallazgos / examen objetivo'],
  ['assessment', 'soap_assessment', 'Assessment', 'Evaluación'],
  ['plan', 'soap_plan', 'Plan', 'Plan']
];
const presentText = value => typeof value === 'string' && value.trim().length > 0;

function collectMedicalDocumentation(patient, data) {
  const catalogForm = data.template_version === 2;
  const fields = catalogForm ? data.template_fields || {} : data;
  const vitals = catalogForm ? fields : data.vitals || {};
  patient.forms.add(catalogForm ? 'catalog' : 'basic');

  const systolic = vitals[catalogForm ? 'bps' : 'systolic_mm_hg'];
  const diastolic = vitals[catalogForm ? 'bpd' : 'diastolic_mm_hg'];
  if (Number.isFinite(systolic) || Number.isFinite(diastolic)) patient.documented.add('blood_pressure');
  if (Number.isFinite(systolic) && Number.isFinite(diastolic)) patient.documented.add('complete_pressure');

  for (const [legacy, catalog] of vitalFields) {
    const source = catalogForm ? catalog : legacy;
    if (source && Number.isFinite(vitals[source])) patient.documented.add(legacy);
  }
  for (const [legacy, catalog] of noteFields) {
    if (presentText(fields[catalogForm ? catalog : legacy])) patient.documented.add(legacy);
  }
  for (const key of ['referral','follow_up_date','consult_request_reason','consult_report','consult_report_date']) {
    if (presentText(fields[key])) patient.documented.add(key);
  }
}

function addMedicalSections(specialty, {group, metric, categories, yes}) {
  const general = specialty === 'general';
  const forms = group('Form usage', 'Uso de formularios');
  metric(forms, general ? 'Basic general visit (v1)' : 'Medical Clearance / vital signs (v1)',
    general ? 'Consulta básica de medicina general (v1)' : 'Medical Clearance / signos vitales (v1)', p => p.forms.has('basic'));
  metric(forms, general ? 'OpenEMR general visit (v2)' : 'SF 513 consultation (v2)',
    general ? 'Consulta general OpenEMR (v2)' : 'Interconsulta SF 513 (v2)', p => p.forms.has('catalog'));
  metric(forms, 'Patients with both forms', 'Pacientes con ambos formularios', p => p.forms.size === 2);

  const measured = group('Patients with a documented measurement', 'Pacientes con una medición registrada');
  function documented(section, key, en, es) {
    metric(section, en, es, patient => patient.documented.has(key) || undefined);
  }
  documented(measured, 'blood_pressure', 'Blood pressure (at least one component)', 'Presión arterial (al menos un componente)');
  documented(measured, 'complete_pressure', 'Systolic and diastolic in the same visit', 'Sistólica y diastólica en la misma consulta');
  for (const [legacy, , en, es] of vitalFields) documented(measured, legacy, en, es);

  if (general) {
    const notes = group('Patients with recorded visit documentation', 'Pacientes con documentación de la consulta');
    for (const [legacy, , en, es] of noteFields) documented(notes, legacy, en, es);
    documented(notes,'referral','Referral field completed (v1)','Campo de derivación completado (v1)');
    documented(notes,'follow_up_date','Follow-up date recorded (v1)','Fecha de seguimiento registrada (v1)');

    const review = group('Affirmative structured review-of-systems responses (v2)', 'Respuestas afirmativas en la revisión por sistemas (v2)');
    for (const [key,en,es] of [
      ['diabetes','Diabetes','Diabetes'], ['asthma','Asthma','Asma'],
      ['glaucoma_history','Family history of glaucoma','Antecedentes familiares de glaucoma']
    ]) {
      metric(review, en, es, patient => {
        const answer = patient.stand[key];
        return answer === 'YES' ? true : answer === 'NO' ? false : undefined;
      });
    }
    return;
  }

  const decisions = group('Recorded Medical Clearance decision (v1)', 'Decisión de aptitud registrada (v1)');
  categories(decisions, [
    ['cleared','Cleared','Apto'], ['not_cleared','Not cleared','No apto'], ['deferred','Deferred','Diferida']
  ], patient => patient.stand.decision);

  const consult = group('SF 513 consultation documentation (v2)', 'Documentación de interconsulta SF 513 (v2)');
  documented(consult, 'consult_request_reason','Reason for request recorded','Motivo de la solicitud registrado');
  documented(consult, 'consult_report','Consultation report recorded','Informe de interconsulta registrado');
  documented(consult, 'consult_report_date','Consultation report date recorded','Fecha del informe registrada');
  for (const [key,en,es] of [
    ['consult_records_reviewed','Records reviewed','Registros revisados'],
    ['consult_patient_examined','Patient examined','Paciente examinado'],
    ['consult_telemedicine','Telemedicine','Telemedicina'],
    ['consult_bedside','Bedside consultation','Interconsulta al pie de cama'],
    ['consult_on_call','On-call consultation','Interconsulta de guardia']
  ]) metric(consult,en,es,patient=>yes(patient.stand[key]));

  const urgency = group('Recorded consultation urgency (SF 513)', 'Urgencia de la interconsulta registrada (SF 513)');
  categories(urgency, [
    ['routine','Routine','De rutina'],['within_72_hours','Within 72 hours','Dentro de 72 horas'],
    ['today','Today','Hoy'],['emergency','Emergency','Emergencia']
  ], patient => patient.stand.consult_urgency);
}

module.exports = {collectMedicalDocumentation, addMedicalSections};
