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
