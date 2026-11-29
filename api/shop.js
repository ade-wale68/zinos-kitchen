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
CREATE TABLE IF NOT EXISTS zk_weekly (
dish_id bigint REFERENCES zk_dishes(id) ON DELETE CASCADE,
weekday integer NOT NULL CHECK(weekday BETWEEN 0 AND 6),
stock integer NOT NULL CHECK(stock>=0), starts time NOT NULL, ends time NOT NULL,
enabled boolean NOT NULL DEFAULT true, PRIMARY KEY(dish_id,weekday), CHECK(ends>starts)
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
const deliveryZones={campus:{label:'University of Ilorin — On campus',fee:500},college:{label:'University of Ilorin — College',fee:1200},offcampus:{label:'University of Ilorin — Off-campus vicinity',fee:1000}};
const accountSchema=`
ALTER TABLE zk_orders ADD COLUMN IF NOT EXISTS deleted_at timestamptz;
ALTER TABLE zk_orders ADD COLUMN IF NOT EXISTS payment_started_at timestamptz;
ALTER TABLE zk_orders ADD COLUMN IF NOT EXISTS stock_released boolean NOT NULL DEFAULT false;
ALTER TABLE zk_orders ADD COLUMN IF NOT EXISTS checkout_url text;
ALTER TABLE zk_orders ADD COLUMN IF NOT EXISTS delivery_zone text;
ALTER TABLE zk_orders ADD COLUMN IF NOT EXISTS delivery_fee integer NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS zk_customers(id uuid PRIMARY KEY,name text NOT NULL,email text UNIQUE NOT NULL,phone text NOT NULL,password_hash text NOT NULL,created timestamptz DEFAULT now());
CREATE TABLE IF NOT EXISTS zk_sessions(token_hash text PRIMARY KEY,customer_id uuid REFERENCES zk_customers(id) ON DELETE CASCADE,expires timestamptz NOT NULL);
ALTER TABLE zk_orders ADD COLUMN IF NOT EXISTS customer_id uuid REFERENCES zk_customers(id);
ALTER TABLE zk_orders ADD COLUMN IF NOT EXISTS payment_status text NOT NULL DEFAULT 'unpaid';
ALTER TABLE zk_orders ADD COLUMN IF NOT EXISTS payment_ref text UNIQUE;
ALTER TABLE zk_customers ADD COLUMN IF NOT EXISTS username text;
ALTER TABLE zk_customers ADD COLUMN IF NOT EXISTS google_sub text;
CREATE UNIQUE INDEX IF NOT EXISTS zk_google_sub_unique ON zk_customers(google_sub);
CREATE UNIQUE INDEX IF NOT EXISTS zk_username_unique ON zk_customers(lower(username));
ALTER TABLE zk_orders ADD COLUMN IF NOT EXISTS status_updated timestamptz DEFAULT now();
CREATE TABLE IF NOT EXISTS zk_reviews(customer_id uuid PRIMARY KEY REFERENCES zk_customers(id), nickname text NOT NULL, rating integer NOT NULL CHECK(rating BETWEEN 1 AND 5), body text NOT NULL, created timestamptz DEFAULT now(), visible boolean DEFAULT true);
CREATE TABLE IF NOT EXISTS zk_media(id uuid PRIMARY KEY, mime text NOT NULL, bytes bytea NOT NULL);
`;
const hashToken=t=>crypto.createHash('sha256').update(t).digest('hex');
const passwordHash=async(p,salt)=>Buffer.from(await new Promise((resolve,reject)=>crypto.scrypt(p,salt,64,(e,k)=>e?reject(e):resolve(k)))).toString('hex');
const sessionToken=req=>String(req.headers.cookie||'').split(';').map(s=>s.trim()).find(s=>s.startsWith('zk_session='))?.slice(11)||'';
async function customer(p,req){const t=sessionToken(req);if(!t)return null;return (await p.query('SELECT c.id,c.name,c.email,c.phone,c.username FROM zk_sessions s JOIN zk_customers c ON c.id=s.customer_id WHERE s.token_hash=$1 AND s.expires>now()',[hashToken(t)])).rows[0]||null}
async function loginSession(p,res,id){const t=crypto.randomBytes(32).toString('hex');await p.query("INSERT INTO zk_sessions VALUES($1,$2,now()+interval '7 days')",[hashToken(t),id]);const existing=res.getHeader('Set-Cookie');res.setHeader('Set-Cookie',[...(Array.isArray(existing)?existing:existing?[existing]:[]),'zk_session='+t+'; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=604800'])}
async function paystack(path,body){if(!process.env.PAYSTACK_SECRET_KEY)throw fail('Online payments are not activated yet',503);const r=await fetch('https://api.paystack.co'+path,{method:body?'POST':'GET',headers:{Authorization:'Bearer '+process.env.PAYSTACK_SECRET_KEY,'Content-Type':'application/json'},body:body?JSON.stringify(body):undefined});const d=await r.json();if(!r.ok||!d.status)throw fail('Payment provider could not complete the request',502);return d.data}
// Reconcile with the provider; never cancel an in-progress transfer or an unknown result.
const checkoutMinutes=()=>{const n=Number(process.env.PAYSTACK_TIMEOUT_MINUTES||30);return Number.isFinite(n)&&n>0?Math.min(n,1440):30};
async function releaseOrderStock(tx,o){if(o.stock_released)return;for(const i of o.items.filter(i=>i.mode==='daily').sort((a,b)=>Number(a.id)-Number(b.id)))await tx.query('UPDATE zk_daily SET stock=stock+$1 WHERE dish_id=$2 AND day=$3',[i.qty,i.id,o.requested]);await tx.query('UPDATE zk_orders SET stock_released=true WHERE id=$1',[o.id])}
async function reconcileOrder(p,id,{remove=false,owner=null}={}){
 const tx=await p.connect();try{await tx.query('BEGIN');
 const o=(await tx.query('SELECT *,requested::text AS requested FROM zk_orders WHERE id::text=$1 FOR UPDATE',[id])).rows[0];
 if(!o||owner&&o.customer_id!==owner)throw fail('Order not found',404);
 if(o.payment_status==='paid'){if(remove)throw fail('Paid orders cannot be deleted',409);await tx.query('COMMIT');return {paid:true,id:o.id}}
 let providerStatus=null,verified=false;
 if(o.payment_ref){
 const v=await paystack('/transaction/verify/'+encodeURIComponent(o.payment_ref));
 if(v.reference!==o.payment_ref||v.currency!=='NGN'||Number(v.amount)!==o.total*100)throw fail('Payment details could not be verified',409);
 providerStatus=v.status;verified=true;
 if(v.status==='success'){
 // A late success must never be lost, even if stock was already released.
 await tx.query("UPDATE zk_orders SET payment_status='paid',deleted_at=NULL,status=CASE WHEN stock_released THEN 'new' ELSE status END,status_updated=now() WHERE id=$1",[o.id]);
 await tx.query('COMMIT');return {paid:true,id:o.id};
 }
 }
 const expired=Date.now()-new Date(o.payment_started_at||o.created).getTime()>=checkoutMinutes()*60000;
 const terminal=verified&&['failed','abandoned','reversed'].includes(providerStatus);
 const cancel=(o.status==='cancelled'&&(!o.payment_ref||terminal))||(!o.payment_ref&&(expired||remove))||(terminal&&expired);
 if(remove&&!cancel)throw fail('Payment is still open or pending. Wait until checkout expires and payment is verified.',409);
 if(cancel){if(o.status==='new'&&!o.deleted_at)await releaseOrderStock(tx,o);await tx.query("UPDATE zk_orders SET status='cancelled',status_updated=now(),deleted_at=CASE WHEN $2 THEN now() ELSE deleted_at END WHERE id=$1",[o.id,remove])}
 await tx.query('COMMIT');return {paid:false,id:o.id,cancelled:cancel||o.status==='cancelled',providerStatus};
 }catch(e){await tx.query('ROLLBACK').catch(()=>{});throw e}finally{tx.release()}
}
async function verifyPayment(p,ref){const o=(await p.query('SELECT id FROM zk_orders WHERE payment_ref=$1',[ref])).rows[0];if(!o)throw fail('Payment reference not found',404);return reconcileOrder(p,o.id)}
async function reconcileDue(p,owner=null){const rows=(await p.query("SELECT id FROM zk_orders WHERE payment_status='unpaid' AND ((status='new' AND (payment_ref IS NOT NULL OR COALESCE(payment_started_at,created)<=now()-($1::int*interval '1 minute'))) OR (payment_ref IS NOT NULL AND status='cancelled' AND COALESCE(payment_started_at,created)>now()-interval '7 days')) AND ($2::uuid IS NULL OR customer_id=$2::uuid) ORDER BY (status='new') DESC,created DESC LIMIT 8",[checkoutMinutes(),owner])).rows;for(const o of rows){try{await reconcileOrder(p,o.id)}catch(e){console.warn('Order reconciliation deferred',o.id,e.status||'error')}}}
const googleEnabled=()=>!!(process.env.GOOGLE_CLIENT_ID&&process.env.GOOGLE_CLIENT_SECRET&&process.env.PUBLIC_SITE_URL);
const googleCallback=()=>new URL('/api/shop?google=callback',process.env.PUBLIC_SITE_URL).href;
const oauthCookie=(req,key)=>String(req.headers.cookie||'').split(';').map(s=>s.trim()).find(s=>s.startsWith(key+'='))?.slice(key.length+1)||'';
function googleRedirect(res,path){res.setHeader('Location',path);return res.status(303).end()}
async function googleFlow(p,req,res){
 if(!googleEnabled())return googleRedirect(res,'/account.html?googleError=setup');
 const q=req.query||{};
 if(q.google==='start'){
 const current=await customer(p,req),linking=q.link==='1';
 if(linking&&!current)return googleRedirect(res,'/account.html?googleError=signin');
 const verifier=crypto.randomBytes(32).toString('base64url'),state=crypto.randomBytes(32).toString('base64url');
 const payload=Buffer.from(JSON.stringify({state,verifier,link:linking?current.id:null,next:q.next==='reviews'?'reviews':'home'})).toString('base64url');
 const signature=crypto.createHmac('sha256',process.env.GOOGLE_CLIENT_SECRET).update(payload).digest('base64url');
 res.setHeader('Set-Cookie','zk_google='+payload+'.'+signature+'; HttpOnly; Secure; SameSite=Lax; Path=/api/shop; Max-Age=600');
 const u=new URL('https://accounts.google.com/o/oauth2/v2/auth');
 u.search=new URLSearchParams({client_id:process.env.GOOGLE_CLIENT_ID,redirect_uri:googleCallback(),response_type:'code',scope:'openid email profile',state,code_challenge:crypto.createHash('sha256').update(verifier).digest('base64url'),code_challenge_method:'S256',prompt:'select_account'}).toString();
 return googleRedirect(res,u.href);
 }
 res.setHeader('Set-Cookie','zk_google=; HttpOnly; Secure; SameSite=Lax; Path=/api/shop; Max-Age=0');
 try{
 const [payload,sig]=oauthCookie(req,'zk_google').split('.');
 if(!payload||!sig||sig!==crypto.createHmac('sha256',process.env.GOOGLE_CLIENT_SECRET).update(payload).digest('base64url'))throw Error('state');
 const ctx=JSON.parse(Buffer.from(payload,'base64url').toString());
 if(!q.code||q.state!==ctx.state)throw Error('state');
 const tokenResponse=await fetch('https://oauth2.googleapis.com/token',{method:'POST',headers:{'Content-Type':'application/x-www-form-urlencoded'},body:new URLSearchParams({code:String(q.code),client_id:process.env.GOOGLE_CLIENT_ID,client_secret:process.env.GOOGLE_CLIENT_SECRET,redirect_uri:googleCallback(),grant_type:'authorization_code',code_verifier:ctx.verifier})});
 const token=await tokenResponse.json();if(!tokenResponse.ok||!token.access_token)throw Error('token');
 const profileResponse=await fetch('https://openidconnect.googleapis.com/v1/userinfo',{headers:{Authorization:'Bearer '+token.access_token}});
 const profile=await profileResponse.json();if(!profileResponse.ok||!profile.sub||profile.email_verified!==true||!profile.email)throw Error('profile');
 const email=String(profile.email).trim().toLowerCase(),sub=String(profile.sub);
 let c=(await p.query('SELECT id,phone FROM zk_customers WHERE google_sub=$1',[sub])).rows[0];
 if(ctx.link){const current=await customer(p,req);if(!current||current.id!==ctx.link||current.email.toLowerCase()!==email)return googleRedirect(res,'/account.html?googleError=match');if(c&&c.id!==current.id)return googleRedirect(res,'/account.html?googleError=match');const linked=await p.query('UPDATE zk_customers SET google_sub=$1 WHERE id=$2 AND (google_sub IS NULL OR google_sub=$1) RETURNING id,phone',[sub,current.id]);if(!linked.rowCount)return googleRedirect(res,'/account.html?googleError=match');c=linked.rows[0];}
 if(!c){const existing=await p.query('SELECT id FROM zk_customers WHERE lower(email)=$1',[email]);if(existing.rowCount)return googleRedirect(res,'/account.html?mode=login&googleError=link');
 const salt=crypto.randomBytes(16).toString('hex'),hash=await passwordHash(crypto.randomBytes(48).toString('hex'),salt);
 const created=await p.query('INSERT INTO zk_customers(id,name,email,phone,password_hash,google_sub) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING RETURNING id,phone',[crypto.randomUUID(),clean(profile.name||email.split('@')[0],250),email,'',salt+':'+hash,sub]);
 c=created.rows[0];if(!c)return googleRedirect(res,'/account.html?mode=login&googleError=link');}
 await loginSession(p,res,c.id);return googleRedirect(res,ctx.link?'/account.html?google=linked':!c.phone?'/account.html?google=complete'+(ctx.next==='reviews'?'&next=reviews':''):ctx.next==='reviews'?'/reviews.html':'/');
 }catch{return googleRedirect(res,'/account.html?googleError=failed')}
}
const fail=(message,status=400)=>Object.assign(new Error(message),{status});
const clean=(v,n=250)=>String(v??'').trim().slice(0,n);
const required=(v,label,n=250)=>{const s=clean(v,n);if(!s)throw fail(label+' is required');return s};
const integer=(v,min,max,label)=>{const n=Number(v);if(!Number.isSafeInteger(n)||n<min||n>max)throw fail('Invalid '+label);return n};
const local=()=>new Intl.DateTimeFormat('sv-SE',{timeZone:'Africa/Lagos',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).format(new Date()).split(' ');
const date=(v)=>{const s=clean(v,10);if(!/^\d{4}-\d{2}-\d{2}$/.test(s)||!Number.isFinite(Date.parse(s))||new Date(s).toISOString().slice(0,10)!==s)throw fail('Invalid date');return s};
const time=(v)=>{const s=clean(v,5);if(!/^([01]\d|2[0-3]):[0-5]\d$/.test(s))throw fail('Invalid time');return s};
const link=(v)=>{const s=clean(v,1000);if(!s)return '';if(/^\/api\/shop\?media=[0-9a-f-]{36}$/.test(s))return s;let u;try{u=new URL(s)}catch{throw fail('Use a valid HTTPS media URL')}if(u.protocol!=='https:')throw fail('Use HTTPS media URLs');return u.href};
const auth=req=>{const expected=process.env.ADMIN_PASSWORD;if(!expected)return false;const provided=String(req.headers.authorization||'').replace(/^Bearer /,'');const a=Buffer.from(provided),b=Buffer.from(expected);return a.length===b.length&&crypto.timingSafeEqual(a,b)};
const status=(v)=>{if(!['new','confirmed','preparing','ready','out_for_delivery','delivered','completed','cancelled'].includes(v))throw fail('Invalid status');return v};
export default async function handler(req,res){
 res.setHeader('Cache-Control','no-store');
 if(!process.env.DATABASE_URL)return res.status(503).json({error:'The kitchen database is not connected yet. Please try again later.'});
 let client;
 try{
 const p=db();await p.query(schema);await p.query(accountSchema);
 const [today,now]=local();
 // Create a fresh inventory row only once per dish and Lagos calendar date.
 // Never overwrite an existing day's remaining stock or a manual date override.
 await p.query(`INSERT INTO zk_daily(dish_id,day,stock,starts,ends)
 SELECT w.dish_id,$1::date,w.stock,w.starts,w.ends FROM zk_weekly w
 JOIN zk_dishes d ON d.id=w.dish_id WHERE w.enabled AND d.enabled AND d.category<>'soup'
 AND w.weekday=EXTRACT(DOW FROM $1::date)
 ON CONFLICT(dish_id,day) DO NOTHING`,[today]);
 if(req.method==='GET'){
 if(req.query?.reconcile==='1'){const secret=process.env.CRON_SECRET;if(!secret||req.headers.authorization!=='Bearer '+secret)throw fail('Unauthorized',401);await reconcileDue(p);return res.json({ok:true})}
 if(['start','callback'].includes(req.query?.google))return googleFlow(p,req,res);
 if(req.query?.support==='1'){const row=(await p.query("SELECT value FROM zk_settings WHERE key='customerService'")).rows[0];return res.json({url:row?.value||''})}
 if(req.query?.media){const m=(await p.query('SELECT mime,bytes FROM zk_media WHERE id::text=$1',[clean(req.query.media,36)])).rows[0];if(!m)return res.status(404).end();res.setHeader('Content-Type',m.mime);res.setHeader('X-Content-Type-Options','nosniff');res.setHeader('Cache-Control','public, max-age=86400');return res.send(m.bytes)}
 if(req.query?.track){const o=(await p.query('SELECT id,status,method,requested::text,status_updated FROM zk_orders WHERE id::text=$1 AND deleted_at IS NULL',[clean(req.query.track,36)])).rows[0];if(!o)throw fail('Tracking link not found',404);return res.json(o)}
 const reviews=(await p.query('SELECT nickname,rating,body,created FROM zk_reviews WHERE visible ORDER BY created DESC LIMIT 100')).rows;
 const dishes=await p.query(`SELECT d.*,s.day::text,s.stock,s.starts::text,s.ends::text FROM zk_dishes d LEFT JOIN zk_daily s ON d.id=s.dish_id AND s.day=$1 WHERE d.enabled ORDER BY d.id`,[today]);
 const settings=await p.query('SELECT * FROM zk_settings');
 return res.json({today,now,googleEnabled:googleEnabled(),deliveryZones,onlinePayment:!!process.env.PAYSTACK_SECRET_KEY,customer:await customer(p,req),reviews,dishes:dishes.rows,settings:Object.fromEntries(settings.rows.map(r=>[r.key,r.value]))});
 }
 if(req.method!=='POST')throw fail('Method not allowed',405);
 const b=typeof req.body==='string'?JSON.parse(req.body):req.body||{};
 if(b.action==='signup'||b.action==='login'){
 const identifier=required(b.action==='signup'?b.email:(b.identifier??b.email),'Email or username',254).toLowerCase(),pw=String(b.password||'');
 const email=identifier;
 if(b.action==='signup'&&(!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)||pw.length<10||pw.length>128))throw fail('Use a valid email and a password of 10–128 characters');
 if(b.action==='login'&&(!pw||pw.length>128))throw fail('Invalid email, username or password',401);
 let c;
 if(b.action==='signup'){
 const username=clean(b.username,30).toLowerCase();if(username&&!/^[a-z0-9_]{3,30}$/.test(username))throw fail('Username must contain 3–30 letters, numbers or underscores');
 const salt=crypto.randomBytes(16).toString('hex'),h=await passwordHash(pw,salt);
 const result=await p.query('INSERT INTO zk_customers(id,name,email,phone,password_hash,username) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING RETURNING id',[crypto.randomUUID(),required(b.name,'Name'),email,required(b.phone,'Phone',50),salt+':'+h,username||null]);if(!result.rowCount)throw fail('Email or username already in use',409);c=result.rows[0];
 }else{c=(await p.query('SELECT * FROM zk_customers WHERE lower(email)=$1 OR lower(username)=$1 LIMIT 1',[identifier])).rows[0];const [salt,h]=(c?.password_hash||'00000000000000000000000000000000:'+ '0'.repeat(128)).split(':');const actual=await passwordHash(pw,salt);if(!c||!crypto.timingSafeEqual(Buffer.from(h,'hex'),Buffer.from(actual,'hex')))throw fail('Invalid email, username or password',401)}
 await loginSession(p,res,c.id);return res.json({ok:true});
 }
 if(b.action==='logout'){await p.query('DELETE FROM zk_sessions WHERE token_hash=$1',[hashToken(sessionToken(req))]);res.setHeader('Set-Cookie','zk_session=; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=0');return res.json({ok:true})}
 if(b.action==='completeProfile'){const c=await customer(p,req);if(!c)throw fail('Sign in first',401);const phone=required(b.phone,'Phone',50),username=clean(b.username,30).toLowerCase();if(username&&!/^[a-z0-9_]{3,30}$/.test(username))throw fail('Username must contain 3–30 letters, numbers or underscores');try{await p.query('UPDATE zk_customers SET phone=$1,username=COALESCE($2,username) WHERE id=$3',[phone,username||null,c.id])}catch(e){if(e.code==='23505')throw fail('Username already in use',409);throw e}return res.json({ok:true})}
 if(b.action==='review'){
 const c=await customer(p,req);if(!c)throw fail('Sign in to review',401);
 await p.query('INSERT INTO zk_reviews(customer_id,nickname,rating,body) VALUES($1,$2,$3,$4) ON CONFLICT(customer_id) DO UPDATE SET nickname=EXCLUDED.nickname,rating=EXCLUDED.rating,body=EXCLUDED.body,created=now(),visible=true',[c.id,b.anonymous===true?(c.username||'Kitchen customer'):c.name,integer(b.rating,1,5,'rating'),required(b.body,'Review',1500)]);return res.json({ok:true});
 }
 if(b.action==='deleteUnpaidOrder'){const c=await customer(p,req);if(!c)throw fail('Please sign in',401);const result=await reconcileOrder(p,clean(b.id,36),{remove:true,owner:c.id});if(result.paid)throw fail('Payment confirmed. Paid orders cannot be deleted',409);return res.json({ok:true})}
 if(b.action==='account'||b.action==='pay'||b.action==='verifyPayment'){
 const c=await customer(p,req);if(!c)throw fail('Please sign in',401);
 if(b.action==='account'){await reconcileDue(p,c.id);const orders=(await p.query('SELECT id,requested::text,items,total,status,payment_status,payment_ref,created,delivery_zone,delivery_fee,method FROM zk_orders WHERE customer_id=$1 AND deleted_at IS NULL ORDER BY created DESC',[c.id])).rows;return res.json({customer:c,orders})}
 const o=(await p.query('SELECT * FROM zk_orders WHERE id::text=$1 AND customer_id=$2 AND deleted_at IS NULL',[clean(b.id,36),c.id])).rows[0];if(!o)throw fail('Order not found',404);
 if(b.action==='verifyPayment'){if(!o.payment_ref)throw fail('Payment has not been started');return res.json(await verifyPayment(p,o.payment_ref))}
 if(o.payment_status==='paid'||o.status==='cancelled')throw fail('This order cannot be paid');
 if(o.method==='delivery'&&!o.delivery_zone)throw fail('Delivery charges for this older order must be confirmed by the kitchen');
 if(!process.env.PAYSTACK_SECRET_KEY)throw fail('Online payments are not activated yet',503);
 if(o.payment_ref){const verified=await verifyPayment(p,o.payment_ref);if(verified.paid)return res.json({paid:true});if(verified.cancelled)throw fail('This order has expired. Place a new order.',409);if(o.checkout_url)return res.json({url:o.checkout_url});throw fail('Payment was already started. Verify the existing payment or contact the kitchen.');}
 const origin=process.env.PUBLIC_SITE_URL;if(!origin)throw fail('Payment callback is not configured',503);
 const ref='zk-'+crypto.randomUUID();const lock=await p.query('UPDATE zk_orders SET payment_ref=$1,payment_started_at=now() WHERE id=$2 AND payment_ref IS NULL AND deleted_at IS NULL AND status='new' AND payment_status='unpaid' RETURNING id',[ref,o.id]);if(!lock.rowCount)throw fail('Payment already started');
 const v=await paystack('/transaction/initialize',{email:c.email,amount:o.total*100,currency:'NGN',reference:ref,callback_url:origin+'/account.html?order='+o.id});
 const url=new URL(v.authorization_url);if(url.protocol!=='https:'||url.hostname!=='checkout.paystack.com')throw fail('Invalid payment checkout URL',502);
 await p.query('UPDATE zk_orders SET checkout_url=$1 WHERE id=$2 AND payment_ref=$3',[url.href,o.id,ref]);
 return res.json({url:url.href});
 }
 if(b.action==='order'){
 const c=await customer(p,req);if(!c)throw fail('Create an account or sign in before ordering',401);await reconcileDue(p);
 const requested=date(b.requested);
 if(requested<today)throw fail('Choose today or a future date');
 if(!['pickup','delivery'].includes(b.method))throw fail('Choose pickup or delivery');
 const name=required(b.name,'Name'),phone=required(b.phone,'Phone',50),address=b.method==='delivery'?required(b.address,'Delivery address',500):'Pickup';
 if(!Array.isArray(b.items)||!b.items.length||b.items.length>30)throw fail('Add between 1 and 30 items');
 client=await p.connect();await client.query('BEGIN');
 const zone=b.method==='delivery'&&Object.hasOwn(deliveryZones,String(b.delivery_zone))?deliveryZones[b.delivery_zone]:null;if(b.method==='delivery'&&!zone)throw fail('Choose a delivery location');const deliveryFee=zone?.fee||0;
 const items=[];let total=deliveryFee;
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
 const id=crypto.randomUUID();await client.query('INSERT INTO zk_orders(id,name,phone,address,method,requested,notes,items,total,customer_id,delivery_zone,delivery_fee) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)',[id,name,phone,address,b.method,requested,clean(b.notes,1000),JSON.stringify(items),total,c.id,zone?.label||null,deliveryFee]);
 await client.query('COMMIT');return res.status(201).json({id,total,deliveryFee});
 }
 if(b.action==='booking'){
 const day=date(b.day);if(day<today)throw fail('Choose a future appointment date');
 const t=time(b.time);if(day===today&&t<=now)throw fail('Choose a future appointment time');
 const id=crypto.randomUUID();
 await p.query('INSERT INTO zk_bookings(id,name,phone,day,time,guests,location,event,notes) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)',[id,required(b.name,'Name'),required(b.phone,'Phone',50),day,t,integer(b.guests,1,100000,'guests'),required(b.location,'Event location',500),required(b.event,'Event type'),clean(b.notes,1000)]);
 return res.status(201).json({id});
 }
 if(!auth(req))throw fail('Invalid admin password',401);
 if(b.action==='upload'){
 const mime=String(b.mime||'');if(!['image/jpeg','image/png','image/webp'].includes(mime))throw fail('Choose JPG, PNG or WebP');
 const bytes=Buffer.from(String(b.data||''),'base64');if(!bytes.length||bytes.length>2000000)throw fail('Image must be under 2 MB');
 const valid=mime==='image/jpeg'?bytes[0]===255&&bytes[1]===216:mime==='image/png'?bytes.subarray(0,8).equals(Buffer.from([137,80,78,71,13,10,26,10])):bytes.toString('ascii',0,4)==='RIFF'&&bytes.toString('ascii',8,12)==='WEBP';if(!valid)throw fail('Invalid image');
 const id=crypto.randomUUID();await p.query('INSERT INTO zk_media VALUES($1,$2,$3)',[id,mime,bytes]);return res.json({url:'/api/shop?media='+id});
 }
 if(b.action==='reviewVisibility'){await p.query('UPDATE zk_reviews SET visible=$1 WHERE customer_id::text=$2',[b.visible===true,clean(b.id,36)]);return res.json({ok:true})}
 if(b.action==='orderLookup'){
 const id=clean(b.id,80).toLowerCase();if(!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(id))throw fail('Enter the full order reference ID');
 const order=(await p.query('SELECT *,requested::text AS requested FROM zk_orders WHERE id=$1::uuid AND deleted_at IS NULL AND payment_status=\'paid\'',[id])).rows[0];if(!order)throw fail('No order found for this reference',404);return res.json({order});
 }
 if(b.action==='orderArchive'){
 const page=integer(b.page??0,0,1000000,'page');const orders=await p.query("SELECT *,requested::text AS requested FROM zk_orders WHERE deleted_at IS NULL AND payment_status='paid' AND status IN ('completed','delivered','cancelled') ORDER BY status_updated DESC NULLS LAST,id LIMIT 51 OFFSET $1",[page*50]);return res.json({orders:orders.rows.slice(0,50),hasMore:orders.rows.length>50,page});
 }
 if(b.action==='customerOrders'){
 const id=required(b.id,'Customer ID',36);
 const c=(await p.query('SELECT id,name,email,phone,username,created FROM zk_customers WHERE id::text=$1',[id])).rows[0];if(!c)throw fail('Customer not found',404);
 const orders=(await p.query('SELECT id,name,phone,address,method,requested::text,notes,items,total,status,payment_status,created,delivery_zone,delivery_fee FROM zk_orders WHERE customer_id=$1 AND deleted_at IS NULL AND payment_status=\'paid\' ORDER BY created DESC',[c.id])).rows;
 return res.json({customer:c,orders});
 }
 if(b.action==='admin'){await reconcileDue(p);
 const [dishes,daily,orders,bookings,settings,reviews,weekly,customers]=await Promise.all([p.query('SELECT * FROM zk_dishes ORDER BY id'),p.query('SELECT s.*,s.day::text AS day,s.starts::text AS starts,s.ends::text AS ends,d.name FROM zk_daily s JOIN zk_dishes d ON d.id=s.dish_id ORDER BY s.day DESC,d.name'),p.query('SELECT *,requested::text AS requested FROM zk_orders WHERE deleted_at IS NULL AND payment_status=\'paid\' AND status NOT IN (\'completed\',\'delivered\',\'cancelled\') ORDER BY created DESC'),p.query('SELECT *,day::text AS day,time::text AS time FROM zk_bookings ORDER BY created DESC LIMIT 500'),p.query('SELECT * FROM zk_settings'),p.query('SELECT * FROM zk_reviews ORDER BY created DESC'),p.query('SELECT w.*,w.starts::text AS starts,w.ends::text AS ends,d.name FROM zk_weekly w JOIN zk_dishes d ON d.id=w.dish_id ORDER BY w.weekday,d.name'),p.query(`SELECT c.id,c.name,c.email,c.phone,c.username,c.created,COUNT(o.id)::int AS order_count,COALESCE(SUM(o.total) FILTER(WHERE o.status<>'cancelled'),0)::text AS order_value,COALESCE(SUM(o.total) FILTER(WHERE o.payment_status='paid'),0)::text AS paid_value,MAX(o.created) AS last_order,ARRAY_REMOVE(ARRAY_AGG(DISTINCT CASE WHEN o.method='delivery' THEN NULLIF(o.address,'') END),NULL) AS addresses FROM zk_customers c LEFT JOIN zk_orders o ON o.customer_id=c.id AND o.deleted_at IS NULL AND o.payment_status='paid' GROUP BY c.id ORDER BY c.created DESC`)]);
 return res.json({today,customers:customers.rows,weekly:weekly.rows,reviews:reviews.rows,dishes:dishes.rows,daily:daily.rows,orders:orders.rows,bookings:bookings.rows,settings:Object.fromEntries(settings.rows.map(r=>[r.key,r.value]))});
 }
 if(b.action==='dish'){
 const data=[required(b.name,'Dish name'),clean(b.description,500),['meal','soup','extra'].includes(b.category)?b.category:'meal',integer(b.price,1,100000000,'price'),link(b.image),b.enabled!==false];
 if(b.id)await p.query('UPDATE zk_dishes SET name=$1,description=$2,category=$3,price=$4,image=$5,enabled=$6 WHERE id=$7',[...data,integer(b.id,1,Number.MAX_SAFE_INTEGER,'dish')]);
 else await p.query('INSERT INTO zk_dishes(name,description,category,price,image,enabled) VALUES($1,$2,$3,$4,$5,$6)',data);
 }else if(b.action==='weekly'){
 const id=integer(b.id,1,Number.MAX_SAFE_INTEGER,'dish'),weekday=integer(b.weekday,0,6,'weekday');
 const starts=time(b.starts),ends=time(b.ends),stock=integer(b.stock,0,100000,'weekly stock');
 if(ends<=starts)throw fail('Choose a valid availability window');
 const d=(await p.query('SELECT category FROM zk_dishes WHERE id=$1',[id])).rows[0];if(!d||d.category==='soup')throw fail('Soups are pre-order only');
 const enabled=b.enabled!==false;
 const tx=await p.connect();try{await tx.query('BEGIN');
 await tx.query('INSERT INTO zk_weekly(dish_id,weekday,stock,starts,ends,enabled) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(dish_id,weekday) DO UPDATE SET stock=EXCLUDED.stock,starts=EXCLUDED.starts,ends=EXCLUDED.ends,enabled=EXCLUDED.enabled',[id,weekday,stock,starts,ends,enabled]);
 if(enabled)await tx.query(`INSERT INTO zk_daily(dish_id,day,stock,starts,ends) SELECT $1,$2::date,$3,$4::time,$5::time WHERE EXTRACT(DOW FROM $2::date)=$6 ON CONFLICT(dish_id,day) DO NOTHING`,[id,today,stock,starts,ends,weekday]);
 await tx.query('COMMIT')}catch(e){await tx.query('ROLLBACK');throw e}finally{tx.release()}
 }else if(b.action==='daily'){
 const id=integer(b.id,1,Number.MAX_SAFE_INTEGER,'dish'),day=date(b.day),starts=time(b.starts),ends=time(b.ends);
 if(day<today||ends<=starts)throw fail('Choose a valid date and availability window');
 const d=(await p.query('SELECT category FROM zk_dishes WHERE id=$1',[id])).rows[0];if(!d||d.category==='soup')throw fail('Soups are pre-order only');
 await p.query('INSERT INTO zk_daily(dish_id,day,stock,starts,ends) VALUES($1,$2,$3,$4,$5) ON CONFLICT(dish_id,day) DO UPDATE SET stock=EXCLUDED.stock,starts=EXCLUDED.starts,ends=EXCLUDED.ends',[id,day,integer(b.stock,0,100000,'stock'),starts,ends]);
 }else if(b.action==='orderStatus'||b.action==='bookingStatus'){
 const table=b.action==='orderStatus'?'zk_orders':'zk_bookings';
 if(!/^[0-9a-f-]{36}$/i.test(b.id))throw fail('Invalid reference');
 await p.query('UPDATE '+table+' SET status=$1'+(table==='zk_orders'?',status_updated=now()':'')+' WHERE id=$2'+(table==='zk_orders'?" AND payment_status='paid' AND deleted_at IS NULL":''),[status(b.status),b.id]);
 }else if(b.action==='settings'){
 const values={headline:clean(b.headline,180),about:clean(b.about,1200),phone:clean(b.phone,50),email:clean(b.email,150),instagram:link(b.instagram),tiktok:link(b.tiktok),whatsapp:link(b.whatsapp),customerService:link(b.customerService),heroVideo:link(b.heroVideo),heroImage:link(b.heroImage),chefPortrait:link(b.chefPortrait),authFoodOne:link(b.authFoodOne),authFoodTwo:link(b.authFoodTwo)};
 for(const [key,value] of Object.entries(values))await p.query('INSERT INTO zk_settings(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value',[key,value]);
 }else throw fail('Unknown action');
 return res.json({ok:true});
 }catch(e){
 if(client)try{await client.query('ROLLBACK')}catch{}
 if(!e.status)console.error(e);
 return res.status(e.status||500).json({error:e.status?e.message:'Something went wrong. Please try again.'});
 }finally{client?.release()}
}
