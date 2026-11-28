import pg from 'pg';
import crypto from 'node:crypto';
const {Pool}=pg;
let pool;
const db=()=>pool??=new Pool({connectionString:process.env.DATABASE_URL,max:3});
const schema=`
CREATE TABLE IF NOT EXISTS zk_dishes (
 id bigserial PRIMARY KEY, name text NOT NULL, description text NOT NULL DEFAULT '', category text NOT NULL DEFAULT 'meal',
 price integer NOT NULL CHECK(price>0), image text NOT NULL DEFAULT '', enabled boolean NOT NULL DEFAULT true
);
CREATE TABLE IF NOT EXISTS zk_daily (
 dish_id bigint REFERENCES zk_dishes(id) ON DELETE CASCADE, day date NOT NULL, stock integer NOT NULL CHECK(stock>=0),
 starts time NOT NULL, ends time NOT NULL, PRIMARY KEY(dish_id,day), CHECK(ends>starts)
);
CREATE TABLE IF NOT EXISTS zk_orders (
 id uuid PRIMARY KEY, created timestamptz DEFAULT now(), name text NOT NULL, phone text NOT NULL,
 address text NOT NULL, method text NOT NULL, requested date NOT NULL, notes text NOT NULL DEFAULT '',
 items jsonb NOT NULL,total integer NOT NULL,status text NOT NULL DEFAULT 'new'
);
CREATE TABLE IF NOT EXISTS zk_bookings (
 id uuid PRIMARY KEY, created timestamptz DEFAULT now(), name text NOT NULL, phone text NOT NULL,
 day date NOT NULL, time time NOT NULL, guests integer NOT NULL, location text NOT NULL, event text NOT NULL,
 notes text NOT NULL DEFAULT '', status text NOT NULL DEFAULT 'new'
);
CREATE TABLE IF NOT EXISTS zk_settings (key text PRIMARY KEY,value text NOT NULL);
`;
const fail=(message,status=400)=>Object.assign(new Error(message),{status});
const clean=(v,n=250)=>String(v??'').trim().slice(0,n);
const required=(v,label,n=250)=>{const s=clean(v,n);if(!s)throw fail(label+' is required');return s};
const integer=(v,min,max,label)=>{const n=Number(v);if(!Number.isSafeInteger(n)||n<min||n>max)throw fail('Invalid '+label);return n};
const local=()=>new Intl.DateTimeFormat('sv-SE',{timeZone:'Africa/Lagos',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).format(new Date()).split(' ');
const date=(v)=>{const s=clean(v,10);if(!/^\d{4}-\d{2}-\d{2}$/.test(s)||!Number.isFinite(Date.parse(s))||new Date(s).toISOString().slice(0,10)!==s)throw fail('Invalid date');return s};
const time=(v)=>{const s=clean(v,5);if(!/^([01]\d|2[0-3]):[0-5]\d$/.test(s))throw fail('Invalid time');return s};
const link=(v)=>{const s=clean(v,1000);if(!s)return '';let u;try{u=new URL(s)}catch{throw fail('Use a valid HTTPS media URL')}if(u.protocol!=='https:')throw fail('Use HTTPS media URLs');return u.href};
const auth=req=>{const expected=process.env.ADMIN_PASSWORD;if(!expected)return false;const provided=String(req.headers.authorization||'').replace(/^Bearer /,'');const a=Buffer.from(provided),b=Buffer.from(expected);return a.length===b.length&&crypto.timingSafeEqual(a,b)};
const status=(v)=>{if(!['new','confirmed','preparing','ready','completed','cancelled'].includes(v))throw fail('Invalid status');return v};
export default async function handler(req,res){
 res.setHeader('Cache-Control','no-store');
 if(!process.env.DATABASE_URL)return res.status(503).json({error:'The kitchen database is not connected yet. Please try again later.'});
 let client;
 try{
 const p=db();await p.query(schema);
 const [today,now]=local();
 if(req.method==='GET'){
 const dishes=await p.query(`SELECT d.*,s.day::text,s.stock,s.starts::text,s.ends::text FROM zk_dishes d LEFT JOIN zk_daily s ON d.id=s.dish_id AND s.day=$1 WHERE d.enabled ORDER BY d.id`,[today]);
 const settings=await p.query('SELECT * FROM zk_settings');
 return res.json({today,now,dishes:dishes.rows,settings:Object.fromEntries(settings.rows.map(r=>[r.key,r.value]))});
 }
 if(req.method!=='POST')throw fail('Method not allowed',405);
 const b=typeof req.body==='string'?JSON.parse(req.body):req.body||{};
 if(b.action==='order'){
 const requested=date(b.requested);
 if(requested<today)throw fail('Choose today or a future date');
 if(!['pickup','delivery'].includes(b.method))throw fail('Choose pickup or delivery');
 const name=required(b.name,'Name'),phone=required(b.phone,'Phone',50),address=b.method==='delivery'?required(b.address,'Delivery address',500):'Pickup';
 if(!Array.isArray(b.items)||!b.items.length||b.items.length>30)throw fail('Add between 1 and 30 items');
 client=await p.connect();await client.query('BEGIN');
 const items=[];let total=0;
 const sorted=[...b.items].sort((a,b)=>Number(a.id)-Number(b.id));
 for(const item of sorted){
 const id=integer(item.id,1,Number.MAX_SAFE_INTEGER,'dish'),qty=integer(item.qty,1,100,'quantity');
 const d=(await client.query('SELECT * FROM zk_dishes WHERE id=$1 AND enabled FOR UPDATE',[id])).rows[0];
 if(!d)throw fail('A dish is no longer on the menu');
 if(item.mode==='daily'){
 if(requested!==today||d.category==='soup')throw fail('Daily specials can only be ordered for today');
 const updated=await client.query('UPDATE zk_daily SET stock=stock-$1 WHERE dish_id=$2 AND day=$3 AND stock >= $1 AND ends>$4::time RETURNING starts::text,ends::text',[qty,id,today,now]);
 if(!updated.rowCount)throw fail(d.name+' has sold out or its ordering window has closed');
 items.push({id,name:d.name,qty,price:d.price,mode:'daily',starts:updated.rows[0].starts,ends:updated.rows[0].ends});
 }else if(item.mode==='preorder'){
 if(requested<=today)throw fail('Pre-orders require a future date');
 items.push({id,name:d.name,qty,price:d.price,mode:'preorder',unit:d.category==='soup'?'litre':'portion'});
 }else throw fail('Invalid order type');
 total+=d.price*qty;if(total>2147483647)throw fail('Order value is too large');
 }
 const id=crypto.randomUUID();await client.query('INSERT INTO zk_orders(id,name,phone,address,method,requested,notes,items,total) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)',[id,name,phone,address,b.method,requested,clean(b.notes,1000),JSON.stringify(items),total]);
 await client.query('COMMIT');return res.status(201).json({id,total});
 }
 if(b.action==='booking'){
 const day=date(b.day);if(day<today)throw fail('Choose a future appointment date');
 const t=time(b.time);if(day===today&&t<=now)throw fail('Choose a future appointment time');
 const id=crypto.randomUUID();
 await p.query('INSERT INTO zk_bookings(id,name,phone,day,time,guests,location,event,notes) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)',[id,required(b.name,'Name'),required(b.phone,'Phone',50),day,t,integer(b.guests,1,100000,'guests'),required(b.location,'Event location',500),required(b.event,'Event type'),clean(b.notes,1000)]);
 return res.status(201).json({id});
 }
 if(!auth(req))throw fail('Invalid admin password',401);
 if(b.action==='admin'){
 const [dishes,daily,orders,bookings,settings]=await Promise.all([p.query('SELECT * FROM zk_dishes ORDER BY id'),p.query('SELECT s.*,s.day::text AS day,s.starts::text AS starts,s.ends::text AS ends,d.name FROM zk_daily s JOIN zk_dishes d ON d.id=s.dish_id ORDER BY s.day DESC,d.name'),p.query('SELECT *,requested::text AS requested FROM zk_orders ORDER BY created DESC LIMIT 500'),p.query('SELECT *,day::text AS day,time::text AS time FROM zk_bookings ORDER BY created DESC LIMIT 500'),p.query('SELECT * FROM zk_settings')]);
 return res.json({today,dishes:dishes.rows,daily:daily.rows,orders:orders.rows,bookings:bookings.rows,settings:Object.fromEntries(settings.rows.map(r=>[r.key,r.value]))});
 }
 if(b.action==='dish'){
 const data=[required(b.name,'Dish name'),clean(b.description,500),b.category==='soup'?'soup':'meal',integer(b.price,1,100000000,'price'),link(b.image),b.enabled!==false];
 if(b.id)await p.query('UPDATE zk_dishes SET name=$1,description=$2,category=$3,price=$4,image=$5,enabled=$6 WHERE id=$7',[...data,integer(b.id,1,Number.MAX_SAFE_INTEGER,'dish')]);
 else await p.query('INSERT INTO zk_dishes(name,description,category,price,image,enabled) VALUES($1,$2,$3,$4,$5,$6)',data);
 }else if(b.action==='daily'){
 const id=integer(b.id,1,Number.MAX_SAFE_INTEGER,'dish'),day=date(b.day),starts=time(b.starts),ends=time(b.ends);
 if(day<today||ends<=starts)throw fail('Choose a valid date and availability window');
 const d=(await p.query('SELECT category FROM zk_dishes WHERE id=$1',[id])).rows[0];if(!d||d.category==='soup')throw fail('Soups are pre-order only');
 await p.query('INSERT INTO zk_daily(dish_id,day,stock,starts,ends) VALUES($1,$2,$3,$4,$5) ON CONFLICT(dish_id,day) DO UPDATE SET stock=EXCLUDED.stock,starts=EXCLUDED.starts,ends=EXCLUDED.ends',[id,day,integer(b.stock,0,100000,'stock'),starts,ends]);
 }else if(b.action==='orderStatus'||b.action==='bookingStatus'){
 const table=b.action==='orderStatus'?'zk_orders':'zk_bookings';
 if(!/^[0-9a-f-]{36}$/i.test(b.id))throw fail('Invalid reference');
 await p.query('UPDATE '+table+' SET status=$1 WHERE id=$2',[status(b.status),b.id]);
 }else if(b.action==='settings'){
 const values={headline:clean(b.headline,180),about:clean(b.about,1200),phone:clean(b.phone,50),email:clean(b.email,150),instagram:link(b.instagram),heroVideo:link(b.heroVideo),heroImage:link(b.heroImage)};
 for(const [key,value] of Object.entries(values))await p.query('INSERT INTO zk_settings(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value',[key,value]);
 }else throw fail('Unknown action');
 return res.json({ok:true});
 }catch(e){
 if(client)try{await client.query('ROLLBACK')}catch{}
 if(!e.status)console.error(e);
 return res.status(e.status||500).json({error:e.status?e.message:'Something went wrong. Please try again.'});
 }finally{client?.release()}
}
