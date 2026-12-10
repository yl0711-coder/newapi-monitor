// Explicit, read-only audit of a stopped local shared SQLite snapshot.
// Includes autoindexes, file/WAL sizes and row-content digests for every application table.
// No native SQLite worker can run beyond the requested wall-clock budget.
import fs from 'node:fs';
import path from 'node:path';
import {createHash} from 'node:crypto';
import {spawnSync} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {DatabaseSync} from 'node:sqlite';
const args=process.argv.slice(2), option=(n,d)=>args.includes(n)?args[args.indexOf(n)+1]:d;
if(!option('--db')||!option('--out'))throw Error('Explicit --db snapshot and --out JSON required');
const file=path.resolve(option('--db')),out=path.resolve(option('--out'));
if(!args.includes('--worker')){
 const budget=Number(option('--budget-ms','1200000'));
 if(!Number.isSafeInteger(budget)||budget<1000||budget>3600000)throw Error('Invalid audit budget');
 const result=spawnSync(process.execPath,[fileURLToPath(import.meta.url),...args,'--worker'],{windowsHide:true,timeout:budget,stdio:['ignore','inherit','inherit']});
 if(result.status!==0)throw Error(`Audit incomplete: ${result.error?.code||result.status}`);
 process.exit(0);
}
const q=n=>'"'+n.replaceAll('"','""')+'"';
const db=new DatabaseSync(file,{readOnly:true,timeout:500});
const json=v=>JSON.stringify(v,(_,x)=>typeof x==='bigint'?{integer:x.toString()}:x instanceof Uint8Array?{blob:Buffer.from(x).toString('base64')}:x);
const stat=p=>fs.existsSync(p)?fs.statSync(p).size:0;
const start=Date.now();
try{
 db.exec('PRAGMA query_only=ON; PRAGMA temp_store=MEMORY; PRAGMA cache_size=-65536; BEGIN');
 const schema=db.prepare("SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name").all();
 const stats=option('--objects-from')?JSON.parse(fs.readFileSync(path.resolve(option('--objects-from')),'utf8')).objects:db.prepare('SELECT name,SUM(pgsize) AS bytes,SUM(payload) AS payload,SUM(unused) AS unused,COUNT(*) AS pages FROM dbstat GROUP BY name').all();
 const objects=stats.map(s=>({...s,...schema.find(x=>x.name===s.name)}));
 const pragmas={};for(const p of ['page_count','page_size','freelist_count'])pragmas[p]=db.prepare('PRAGMA '+p).get()[p];
 const report={observed_at:new Date().toISOString(),database:file,read_only:true,pragmas,
  files:{database_bytes:stat(file),wal_bytes:stat(file+'-wal'),shm_bytes:stat(file+'-shm')},objects,object_measurement_input:option('--objects-from')||null,
  index_bytes:objects.filter(o=>o.type==='index').reduce((n,o)=>n+o.bytes,0),
  tables:[],shared_content:[],daily_growth:null,retention_stability:{status:'insufficient_observation',required_days:4}};
 report.allocated_bytes=pragmas.page_count*pragmas.page_size;
 report.reusable_bytes=pragmas.freelist_count*pragmas.page_size;
 report.used_bytes=report.allocated_bytes-report.reusable_bytes;
 for(const s of schema.filter(s=>s.type==='table'&&!s.name.startsWith('sqlite_'))){
  const rows=db.prepare('SELECT COUNT(*) AS n FROM '+q(s.name)).get().n;
  report.tables.push({name:s.name,rows});
  const columns=db.prepare('PRAGMA table_info('+q(s.name)+')').all();
  const pk=columns.filter(c=>c.pk).sort((a,b)=>a.pk-b.pk).map(c=>q(c.name));
  const statement=db.prepare('SELECT * FROM '+q(s.name)+' ORDER BY '+(pk.length?pk.join(','):'rowid'));
  statement.setReadBigInts(true);
  const digest=createHash('sha256');
  for(const row of statement.iterate())digest.update(json(row)+'\n');
  report.shared_content.push({table:s.name,rows,sha256:digest.digest('hex'),schema_sha256:createHash('sha256').update(json(schema.filter(x=>x.tbl_name===s.name))).digest('hex')});
 }
 if(option('--previous')){
  const prev=JSON.parse(fs.readFileSync(path.resolve(option('--previous')),'utf8'));
  const seconds=(Date.parse(report.observed_at)-Date.parse(prev.observed_at))/1000;
  if(seconds>0)report.daily_growth={observation_seconds:seconds,file_delta_bytes:report.files.database_bytes-prev.files.database_bytes,wal_delta_bytes:report.files.wal_bytes-prev.files.wal_bytes,used_delta_bytes:report.used_bytes-prev.used_bytes,used_bytes_per_day:(report.used_bytes-prev.used_bytes)*86400/seconds,extrapolation_only:seconds<86400};
  report.shared_content_unchanged=json(report.shared_content)===json(prev.shared_content);
  // A short migration interval is never evidence of steady-state retention.
  report.retention_stability.observation_days=seconds/86400;
 }
 report.elapsed_ms=Date.now()-start;
 db.exec('ROLLBACK');
 fs.mkdirSync(path.dirname(out),{recursive:true});fs.writeFileSync(out,JSON.stringify(report,null,2)+'\n');
 console.log(JSON.stringify({output:out,elapsed_ms:report.elapsed_ms,files:report.files,index_bytes:report.index_bytes,used_bytes:report.used_bytes,shared_content_unchanged:report.shared_content_unchanged}));
}finally{db.close()}
