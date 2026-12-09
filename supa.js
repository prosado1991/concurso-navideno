/* Conector con Supabase.
   Imita la API de datos que usaba la versión de Claude (db / user / assets)
   para que el resto de la web funcione igual, pero guardando todo en Supabase. */
(function(){
  const CFG = window.SUPA_CONFIG || {};
  if (!CFG.url || !CFG.key || CFG.url.includes('PEGA_AQUI') || !window.supabase) return;
  const sb = window.supabase.createClient(CFG.url, CFG.key, { auth: { persistSession: false } });
  const BUCKET = 'fotos';

  // ----- caché local + suscriptores -----
  const store = {};            // coll -> Map(id -> data)
  const colSubs = {};          // coll -> [cb]
  const docSubs = {};          // "coll/id" -> [cb]
  const loaded = {};           // coll -> Promise
  const errSubs = [];
  const mapOf = c => store[c] || (store[c] = new Map());

  function emit(coll, id){
    const m = mapOf(coll);
    (colSubs[coll]||[]).forEach(cb => cb(colSnap(coll)));
    if (id != null) (docSubs[coll+'/'+id]||[]).forEach(cb => cb(docSnap(coll, id)));
    else Object.keys(docSubs).filter(k => k.startsWith(coll+'/')).forEach(k => docSubs[k].forEach(cb => cb(docSnap(coll, k.slice(coll.length+1)))));
  }
  const meta = { fromCache:false, hasPendingWrites:false };
  function colSnap(coll){
    const m = mapOf(coll);
    return { metadata: meta, size: m.size, empty: m.size===0,
      docs: [...m.entries()].map(([id, data]) => ({ id, exists:true, data: () => ({...data}) })) };
  }
  function docSnap(coll, id){
    const m = mapOf(coll); const has = m.has(id);
    return { id, exists: has, metadata: meta, data: () => has ? {...m.get(id)} : undefined };
  }
  function load(coll){
    if (!loaded[coll]) loaded[coll] = (async () => {
      const all = []; let from = 0; const page = 1000;
      while (true){
        const { data, error } = await sb.from('docs').select('id,data').eq('coll', coll).range(from, from+page-1);
        if (error) throw error;
        all.push(...data); if (data.length < page) break; from += page;
      }
      const m = mapOf(coll); m.clear(); all.forEach(r => m.set(r.id, r.data||{}));
      emit(coll);
    })().catch(e => { loaded[coll] = null; errSubs.forEach(f=>f(e)); throw e; });
    return loaded[coll];
  }

  // ----- tiempo real -----
  let channel = null;
  function ensureRealtime(){
    if (channel) return;
    channel = sb.channel('docs-all')
      .on('postgres_changes', { event:'*', schema:'public', table:'docs' }, p => {
        const row = p.eventType==='DELETE' ? p.old : p.new; if (!row || !row.coll) return;
        const m = mapOf(row.coll);
        if (p.eventType==='DELETE') m.delete(row.id); else m.set(row.id, row.data||{});
        emit(row.coll, row.id);
      })
      .subscribe(status => {
        // al reconectar, recargamos todo por si nos perdimos algo
        if (status==='SUBSCRIBED') Object.keys(loaded).forEach(c => { loaded[c] = null; load(c).catch(()=>{}); });
      });
  }
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState==='visible') Object.keys(loaded).forEach(c => { loaded[c] = null; load(c).catch(()=>{}); });
  });

  const split = path => { const i = path.indexOf('/'); return [path.slice(0,i), path.slice(i+1)]; };
  const clean = o => JSON.parse(JSON.stringify(o||{}));

  function doc(path){
    const [coll, id] = split(path);
    return {
      async get(){ const { data, error } = await sb.from('docs').select('data').eq('coll',coll).eq('id',id).maybeSingle(); if (error) throw error;
        return { id, exists: !!data, data: () => data ? {...data.data} : undefined }; },
      async set(obj){ const d = clean(obj); mapOf(coll).set(id, d); emit(coll, id);
        const { error } = await sb.from('docs').upsert({ coll, id, data: d, updated_at: new Date().toISOString() }); if (error) throw error; },
      async update(patch){ const p = clean(patch); const m = mapOf(coll); m.set(id, {...(m.get(id)||{}), ...p}); emit(coll, id);
        const { error } = await sb.rpc('doc_merge', { c: coll, i: id, p }); if (error) throw error; },
      async delete(){ mapOf(coll).delete(id); emit(coll, id);
        const { error } = await sb.from('docs').delete().eq('coll',coll).eq('id',id); if (error) throw error; },
      onSnapshot(cb, err){ (docSubs[path] = docSubs[path]||[]).push(cb); if (err) errSubs.push(err); ensureRealtime();
        load(coll).then(() => cb(docSnap(coll, id))).catch(e => err && err(e));
        return () => { docSubs[path] = (docSubs[path]||[]).filter(f=>f!==cb); }; }
    };
  }
  function collection(coll){
    return {
      onSnapshot(cb, err){ (colSubs[coll] = colSubs[coll]||[]).push(cb); if (err) errSubs.push(err); ensureRealtime();
        load(coll).then(() => cb(colSnap(coll))).catch(e => err && err(e));
        return () => { colSubs[coll] = (colSubs[coll]||[]).filter(f=>f!==cb); }; },
      doc: id => doc(coll+'/'+id)
    };
  }
  const db = { doc, collection };

  // ----- usuario: cada móvil tiene su propio identificador -----
  function deviceId(){
    let v = null; try { v = localStorage.getItem('cpn-device'); } catch(_){}
    if (!v){ v = 'dev_' + (crypto.randomUUID ? crypto.randomUUID() : Math.random().toString(36).slice(2)+Date.now().toString(36));
      try { localStorage.setItem('cpn-device', v); } catch(_){} }
    return v;
  }
  const isAdmin = () => { try { return localStorage.getItem('cpn-admin') === String(CFG.adminPin||''); } catch(_){ return false; } };
  const user = { id: async () => deviceId(), isOwner: async () => !!CFG.adminPin && isAdmin() };

  // ----- fotos en Supabase Storage -----
  const assets = {
    async upload(blob){
      const ext = (blob.type||'').includes('png') ? 'png' : 'jpg';
      const name = Date.now().toString(36) + '-' + Math.random().toString(36).slice(2,8) + '.' + ext;
      const { error } = await sb.storage.from(BUCKET).upload(name, blob, { contentType: blob.type || 'image/jpeg', upsert: false, cacheControl: '31536000' });
      if (error) throw error;
      const { data } = sb.storage.from(BUCKET).getPublicUrl(name);
      return { id: name, url: data.publicUrl };
    },
    async delete(id){ await sb.storage.from(BUCKET).remove([id]); }
  };

  window.SUPA = { db, user, assets, client: sb,
    adminLogin(pin){ if (String(pin) === String(CFG.adminPin||'') && CFG.adminPin){ try{ localStorage.setItem('cpn-admin', String(pin)); }catch(_){} return true; } return false; },
    adminLogout(){ try{ localStorage.removeItem('cpn-admin'); }catch(_){} } };
})();
