'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const crypto=require('node:crypto');
const {once}=require('node:events');
const express=require('express');
const jwt=require('jsonwebtoken');
const mysql=require('mysql2/promise');
const {databaseConfig}=require('../../scripts/migrateHealthWristbands');
const {createClinicalSandboxRouter}=require('./clinicalSandbox');

test('event report HTTP and development DB: amendment replaces its parent, archived patients disappear, and specialty access determines sources',{
 skip:process.env.RUN_CLINICAL_SANDBOX_INTEGRATION!=='development',timeout:120000
},async()=>{
  const config=databaseConfig('development');
  assert.notEqual(config.host.toLowerCase(),databaseConfig('production').host.toLowerCase());
  const db=mysql.createPool({...config,multipleStatements:false,connectionLimit:4,dateStrings:true});
  const suffix=crypto.randomUUID(), secret=crypto.randomBytes(32).toString('hex');
  let server,eventId;
  const actors=[];
  try {
    async function user(role) {
      const [[row]]=await db.query('SELECT id FROM role WHERE name=?',[role]);
      const [created]=await db.query("INSERT INTO user(username,firstname,lastname,role_id,enabled,deleted,language) VALUES(?,?,?,?,'Y','N','en')",
        ['__rep_'+suffix.slice(0,8)+'_'+role,'Synthetic','Report QA',row.id]);
      actors.push(created.insertId);
      return {id:created.insertId,token:jwt.sign({data:JSON.stringify({id:created.insertId,role})},secret,{expiresIn:'5m'})};
    }
    const manager=await user('admin'), staff=await user('eventvolunteer');
    const app=express();app.use(express.json());app.use('/clinical',createClinicalSandboxRouter({db,env:{JWT_SECRET:secret,CLINICAL_SANDBOX_ENABLED:'true'}}));
    server=app.listen(0,'127.0.0.1');await once(server,'listening');
    async function call(actor,path,status,body){
      const response=await fetch('http://127.0.0.1:'+server.address().port+'/clinical'+path,{method:body?'POST':'GET',headers:{'Content-Type':'application/json',Authorization:'Bearer '+actor.token},body:body?JSON.stringify(body):undefined});
      const json=await response.json();
      assert.equal(response.status,status,JSON.stringify(json.error));return json;
    }
    const event=(await call(manager,'/events',201,{name:'Synthetic report '+suffix.slice(0,8),start_date:'2026-12-05',end_date:'2026-12-06',grant_self:false})).event;
    eventId=event.id;
    const base='/events/'+eventId;
    await call(manager,base+'/grants',200,{user_id:staff.id,specialties:['dental'],can_write:false,can_finalize:false});
    async function patient(){
      return (await call(manager,base+'/patients',201,{display_name:'Synthetic Report',date_of_birth:'2000-01-01',synthetic_confirmed:true,idempotency_key:crypto.randomUUID()})).patient;
    }
    const current=await patient(), archived=await patient();
    // Seed immutable historical snapshots. This test exercises the real report API and SQL without an OpenEMR write.
    async function snapshot(patientId,specialty,data,status='draft',parent=null){
      const id=crypto.randomUUID();
      await db.query('INSERT INTO clinical_sandbox_record(id,event_id,patient_id,specialty,data,recorded_by,supersedes_record_id,status,idempotency_key,request_hash) VALUES(?,?,?,?,?,?,?,?,?,?)',
        [id,eventId,patientId,specialty,JSON.stringify(data),manager.id,parent,status,id,'a'.repeat(64)]);
      return id;
    }
    const fields=values=>({template_version:2,template_id:'federal-dental-v2',template_fields:values});
    const original=await snapshot(current.id,'dental',fields({dental_extractions_count:5,dental_fillings_count:3}),'final');
    await snapshot(current.id,'dental',fields({dental_extractions_count:2}),'draft',original);
    await snapshot(current.id,'clearance',{screen_abnormal_bp:'yes'});
    await snapshot(archived.id,'dental',fields({dental_extractions_count:99}));
    await db.query('UPDATE clinical_sandbox_patient SET deleted_at=CURRENT_TIMESTAMP(3),deleted_by=? WHERE event_id=? AND id=?',[manager.id,eventId,archived.id]);
    const [full,limited]=await Promise.all([call(manager,base+'/reports/dental',200),call(staff,base+'/reports/dental',200)]);
    const metric=(r,section,name)=>r.sections.find(s=>s.en===section).rows.find(row=>row.en===name);
    assert.equal(full.total_patients,1);
    assert.equal(metric(full,'Dental services','Extractions').count,2);
    assert.equal(metric(full,'Dental services','Fillings').known,0);
    assert.equal(metric(full,'Abnormal screening results','Blood pressure').count,1);
    assert.equal(limited.includes_clearance,false);
    assert.equal(metric(limited,'Abnormal screening results','Blood pressure').known,0);
    const vision=await call(manager,base+'/reports/optometry',200);
    assert.equal(vision.total_patients,0);
    assert.equal(vision.operations.service_value_usd,null);

    const generalFinal=await snapshot(current.id,'general',{assessment:'Superseded QA note',vitals:{glucose_mg_dl:91}},'final');
    await snapshot(current.id,'general',{plan:'Synthetic plan'},'draft',generalFinal);
    await snapshot(archived.id,'general',{vitals:{glucose_mg_dl:90}});
    const records=base+'/patients/'+current.id+'/records';
    async function visit(specialty,data) {
      await call(manager,records,201,{specialty,data,synthetic_confirmed:true,idempotency_key:crypto.randomUUID()});
    }
    await visit('general',{template_version:2,template_id:'openemr-general-v2',template_fields:{bps:118,bpd:79}});
    await visit('clearance',{decision:'deferred',vitals:{pulse_bpm:75}});
    await visit('clearance',{template_version:2,template_id:'federal-consult-v2',template_fields:{consult_urgency:'routine',consult_patient_examined:'yes'}});
    await call(staff,base+'/reports/general',403);
    await call(staff,base+'/reports/clearance',403);
    await call(manager,base+'/grants',200,{user_id:staff.id,specialties:['general'],can_write:false,can_finalize:false});
    const [general, generalStaff, clearance]=await Promise.all([
      call(manager,base+'/reports/general',200),call(staff,base+'/reports/general',200),call(manager,base+'/reports/clearance',200)
    ]);
    assert.equal(general.total_patients,1);
    assert.equal(metric(general,'Patients with a documented measurement','Systolic and diastolic in the same visit').count,1);
    assert.equal(metric(general,'Patients with a documented measurement','Blood glucose').known,0);
    assert.equal(metric(general,'Patients with recorded visit documentation','Assessment').known,0);
    assert.equal(metric(general,'Abnormal screening results','Blood pressure').count,1);
    assert.equal(generalStaff.includes_clearance,false);
    assert.ok(!generalStaff.sections.some(section=>section.en==='Abnormal screening results'));
    assert.equal(clearance.total_patients,1);
    assert.equal(clearance.includes_clearance,false);
    assert.equal(metric(clearance,'Form usage','Patients with both forms').count,1);
    assert.equal(metric(clearance,'SF 513 consultation documentation (v2)','Patient examined').count,1);
    assert.equal(metric(clearance,'Recorded Medical Clearance decision (v1)','Deferred').count,1);
    await call(manager,base+'/grants',200,{user_id:staff.id,specialties:['clearance'],can_write:false,can_finalize:false});
    const clearanceStaff=await call(staff,base+'/reports/clearance',200);
    assert.deepEqual(clearanceStaff,clearance);
  } finally {
    if(server) await new Promise(resolve=>server.close(resolve));
    try {
      if(eventId) await db.query('DELETE FROM clinical_sandbox_event WHERE id=?',[eventId]);
      if(actors.length) {
        await db.query('DELETE FROM clinical_sandbox_audit WHERE actor_user_id IN (?)',[actors]);
        await db.query('DELETE FROM user WHERE id IN (?)',[actors]);
      }
    } finally {await db.end();}
  }
});
