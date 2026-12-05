'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {buildEventReport}=require('./clinicalEventReport');
const event={name:'Synthetic test',start_date:'2026-12-05',end_date:'2026-12-07'};
const record=(id,specialty,fields,profile={})=>({patient_id:id,specialty,dob:'1980-12-06',sex:'Female',data:{template_version:2,template_fields:fields},...profile});
const section=(report,name)=>report.sections.find(s=>s.en===name).rows;
const measure=(report,group,name)=>section(report,group).find(r=>r.en===name);
test('dental report counts distinct people and event cumulative procedure counts and distinguishes incomplete answers',()=>{
  const rows=[
    record(10,'dental',{dental_extractions_count:2,dental_fillings_count:0,dental_preventive_cleaning:'yes',dental_diabetes:'yes',report_zip:'other',report_zip_other:'01234',condition_other_detail:'Fictional free text'}),
    record(10,'dental',{dental_extractions_count:2,dental_fillings_count:0,dental_preventive_cleaning:'yes'}),
    record(11,'dental',{dental_extractions_count:0,report_zip:'92220',screen_abnormal_glucose:'no',condition_glaucoma:'no'},{dob:'2009-12-06',sex:'Unknown'}),
    record(10,'clearance',{}, {data:{screen_abnormal_bp:'yes',vitals:{blood_glucose:126}}}),
    record(99,'clearance',{screen_abnormal_glucose:'yes'})
  ];
  const report=buildEventReport(event,'dental',rows,true);
  assert.equal(report.total_patients,2);
  const findings=measure(report,'Abnormal screening results','Any abnormal screening result');
  assert.equal(findings.count,1);
  assert.equal(findings.known,1); // Only one negative screening for the second patient, the other three are unreported.
  assert.equal(measure(report,'Abnormal screening results','Blood glucose').count,0);
  assert.equal(measure(report,'Dental services','Extractions').count,2);
  assert.equal(measure(report,'Dental services','Patients · Extractions').count,1);
  assert.equal(measure(report,'Dental services','Fillings').known,1);
  assert.equal(measure(report,'Age at event start','0–16').count,1);
  assert.equal(measure(report,'Age at event start','36–50').count,1);
  assert.equal(measure(report,'Fictional ZIP codes','Other · 01234').count,1);
  assert.equal(measure(report,'Reported or identified conditions','Any documented condition').count,1);
  assert.doesNotMatch(JSON.stringify(report),/Fictional free text|patient_id|date_of_birth|1980-12-06/);
  const limited=buildEventReport(event,'dental',rows,false);
  assert.equal(measure(limited,'Abnormal screening results','Any abnormal screening result').known,0);
});
test('dental procedure status, legacy quantities and historical eye conditions use separate sources',()=>{
  const rows = [
    record(1,'dental',{dental_extractions_count:4,dental_xrays_count:1,condition_glaucoma:'yes',condition_cataracts:'yes'}),
    record(1,'dental',{dental_extractions_performed:'yes',dental_xrays_performed:'unknown'}),
    record(2,'dental',{dental_extractions_count:2,dental_fillings_count:0}),
    record(3,'dental',{dental_extractions_count:7}),
    record(3,'dental',{dental_extractions_performed:'no',dental_fillings_performed:'no',dental_fillings_count:0}),
    record(4,'dental',{dental_extractions_performed:'unknown',dental_xrays_performed:'yes'}),
    record(4,'dental',{dental_xrays_count:3}),
    record(5,'dental',{dental_fillings_performed:'yes',dental_fillings_count:2})
  ];
  const report=buildEventReport(event,'dental',rows,false);
  const dental=name=>{const {count,known}=measure(report,'Dental services',name);return [count,known];};
  assert.deepEqual(dental('Patients · Extractions'),[2,3]);
  assert.deepEqual(dental('Extractions · No'),[1,3]);
  assert.deepEqual(dental('Extractions · Unknown'),[1,4]);
  assert.deepEqual(dental('Extractions · Not recorded'),[1,5]);
  assert.deepEqual(dental('Extractions'),[2,1]);
  assert.deepEqual(dental('Patients · Fillings'),[1,3]);
  assert.deepEqual(dental('Fillings'),[2,3]);
  assert.deepEqual(dental('Dental X-rays'),[3,1]);
  const conditions='Reported or identified conditions';
  assert.equal(measure(report,conditions,'Glaucoma'),undefined);
  assert.equal(measure(report,conditions,'Cataracts'),undefined);
  assert.equal(measure(report,conditions,'Any documented condition').known,0);
});
test('vision report uses recorded pairs and referral reasons separately from documented diagnoses',()=>{
  const rows=[
    record(1,'optometry',{vision_pairs_single:2,vision_pairs_progressive:0,vision_referred:'yes',condition_glaucoma:'yes',vision_referral_diabetes:'yes',vision_exam_history:'never',report_zip:'other',report_zip_other:'NAME!'}),
    record(2,'optometry',{vision_pairs_bifocal:1,vision_pairs_single:0,vision_referred:'no',vision_referral_diabetes:'no',report_zip:'other',report_zip_other:'92583'},{dob:'1900-01-01'}),
    record(1,'optometry',{vision_pairs_single:1,screen_abnormal_bp:'unknown'})
  ];
  const report=buildEventReport(event,'optometry',rows,true);
  assert.equal(measure(report,'Vision services','Total documented pairs ordered').count,2);
  assert.equal(measure(report,'Vision services','Referred for continued care').count,1);
  assert.equal(measure(report,'Recorded reasons for referral','Glaucoma').known,0);
  assert.equal(measure(report,'Reported or identified conditions','Glaucoma').count,1);
  assert.equal(measure(report,'Reported or identified conditions','Cataracts').known,0);
  assert.equal(measure(report,'Recorded reasons for referral','Diabetes').count,1);
  assert.equal(measure(report,'Previous eye examination','Never had an exam').count,1);
  assert.equal(measure(report,'Age at event start','101+').count,1);
  assert.equal(measure(report,'Fictional ZIP codes','Other ZIP unspecified').count,1);
  assert.equal(measure(report,'Fictional ZIP codes','92583').count,1);
  assert.doesNotMatch(JSON.stringify(report),/NAME!/);
});
test('age boundaries use birthdays at event start, unknown stays missing, and an explicit zero is known',()=>{
  const ages=[0,16,17,35,36,50,51,100,101];
  const rows=ages.map((age,i)=>record(i,'dental',{dental_xrays_count:0},{dob:String(2026-age)+'-12-05'}));
  rows.push(record(10,'dental',{},{dob:'2027-01-01'}));
  const report=buildEventReport(event,'dental',rows,false);
  assert.deepEqual(section(report,'Age at event start').map(r=>r.count),[2,2,2,2,1,1]);
  assert.equal(measure(report,'Dental services','Dental X-rays').known,9);
  assert.equal(measure(report,'Dental services','Dental X-rays').count,0);
});

test('general visits count distinct patients across both versions and never combine blood pressure readings from separate visits',()=>{
  const legacy=(id,data)=>record(id,'general',{}, {data});
  const rows=[
    legacy(1,{vitals:{systolic_mm_hg:122,oxygen_saturation_pct:0},assessment:'Private synthetic assessment',referral:'Private referral'}),
    record(1,'general',{bpd:71,soap_plan:'Private care plan',diabetes:'YES',glaucoma_history:'NO'}),
    record(1,'general',{diabetes:'N/A'}),
    record(2,'general',{bps:119,bpd:76,asthma:'NO',glaucoma_history:'YES',temperature:99}),
    record(1,'clearance',{}, {data:{screen_abnormal_bp:'yes',vitals:{glucose_mg_dl:155}}}),
    record(15,'clearance',{}, {data:{screen_abnormal_spo2:'yes'}})
  ];
  const report=buildEventReport(event,'general',rows,true);
  const measured='Patients with a documented measurement';
  const documentation='Patients with recorded visit documentation';
  const review='Affirmative structured review-of-systems responses (v2)';
  assert.equal(report.total_patients,2);
  assert.equal(measure(report,'Form usage','Patients with both forms').count,1);
  assert.equal(measure(report,measured,'Blood pressure (at least one component)').count,2);
  assert.equal(measure(report,measured,'Systolic and diastolic in the same visit').count,1);
  assert.equal(measure(report,measured,'Oxygen saturation').count,1);
  assert.equal(measure(report,measured,'Blood glucose').known,0); // Measurements belong to the stand that recorded them.
  assert.equal(measure(report,documentation,'Assessment').count,1);
  assert.equal(measure(report,documentation,'Plan').count,1);
  assert.equal(measure(report,review,'Diabetes').known,0);
  assert.equal(measure(report,review,'Family history of glaucoma').count,1);
  assert.equal(measure(report,review,'Asthma').known,1);
  assert.equal(measure(report,review,'Asthma').count,0);
  assert.equal(measure(report,'Abnormal screening results','Blood pressure').count,1);
  const restricted=buildEventReport(event,'general',rows,false);
  assert.ok(!restricted.sections.some(s=>s.en==='Abnormal screening results'));
  assert.doesNotMatch(JSON.stringify(report),/Private care plan|Private synthetic assessment|Private referral|1980-12-06/);
});

test('Medical Clearance covers v1 decisions and SF 513 responses without inferring a decision or screening result',()=>{
  const rows=[
    record(1,'clearance',{}, {data:{decision:'cleared',screen_abnormal_glucose:'yes',vitals:{glucose_mg_dl:105}}}),
    record(1,'clearance',{}, {data:{decision:'deferred',screen_abnormal_glucose:'no'}}),
    record(1,'clearance',{consult_urgency:'today',consult_bedside:'no',consult_records_reviewed:'yes',consult_report:'Private SF 513 text'}),
    record(2,'clearance',{consult_urgency:'emergency',consult_patient_examined:'unknown',consult_provisional_diagnosis:'Private diagnosis',screen_abnormal_bp:'yes'}),
    record(3,'clearance',{}, {data:{vitals:{systolic_mm_hg:200,diastolic_mm_hg:110}}})
  ];
  const report=buildEventReport(event,'clearance',rows,false);
  const decisions='Recorded Medical Clearance decision (v1)';
  const consult='SF 513 consultation documentation (v2)';
  assert.equal(report.total_patients,3);
  assert.equal(measure(report,'Form usage','SF 513 consultation (v2)').count,2);
  assert.equal(measure(report,'Form usage','Medical Clearance / vital signs (v1)').count,2);
  assert.equal(measure(report,decisions,'Cleared').count,0);
  assert.equal(measure(report,decisions,'Deferred').count,1);
  assert.equal(measure(report,decisions,'Not reported').count,2);
  assert.equal(measure(report,'Recorded consultation urgency (SF 513)','Emergency').count,1);
  assert.equal(measure(report,consult,'Records reviewed').count,1);
  assert.equal(measure(report,consult,'Patient examined').known,0);
  assert.equal(measure(report,consult,'Consultation report recorded').count,1);
  assert.equal(measure(report,'Abnormal screening results','Blood pressure').count,1);
  assert.equal(measure(report,'Abnormal screening results','Blood pressure').known,1);
  assert.equal(measure(report,'Abnormal screening results','Blood glucose').count,0);
  assert.doesNotMatch(JSON.stringify(report),/Private diagnosis|Private SF 513 text|1980-12-06/);
});
