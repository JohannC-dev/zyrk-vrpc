// Independent brute force: all series, factor 11, window 15s, "both" mode.
use std::collections::HashMap;
use token_history::{serve::ops, thp2::Store};
const SINCE: i64 = 1793491200000; const UNTIL: i64 = SINCE + 2*86_400_000;
const D: i64 = 15_000; const F: u128 = 11; const MIN: i64 = 1_000_000;
#[derive(Clone,Copy)] struct R { key:(i64,u64,u32), t:i64, q:u128, k:u128 }
fn ge(a:u128,b:u128)->bool{ match b.checked_mul(F){Some(x)=>a>=x,None=>false} }
// rise i->j : price_j >= 11*price_i  <=> qj*ki >= 11*qi*kj
fn rise(i:&R,j:&R)->bool{ ge(j.q*i.k, i.q*j.k) }
fn fall(i:&R,j:&R)->bool{ ge(i.q*j.k, j.q*i.k) }
fn main()->anyhow::Result<()>{
  let src = std::path::Path::new("/home/johann/.t3/worktrees/token-history/t3-b8304419/data/price-signals/source");
  let mut s = Store::open(src)?;
  let mut series: HashMap<(String,String,String,u8,u8),Vec<R>> = HashMap::new();
  let (mut backwards_hourblock, mut late)= (0u64,0u64);
  for hour in SINCE/3_600_000 .. UNTIL/3_600_000 {
    let blocks: Vec<u32> = s.db.prepare("SELECT id FROM blocks WHERE hour=? ORDER BY id")?.query_map([hour],|r|r.get(0))?.collect::<Result<_,_>>()?;
    for b in blocks { let rows = s.block(hour,b)?.1.to_vec(); for row in rows.iter() {
      let line = row.get("_archiveLine").or_else(||row.get("_liveLine")).and_then(|v|v.as_u64()).unwrap();
      let mut v=vec![]; ops::row_ops(row,&mut v);
      for o in v {
        if o.quote_mint!=ops::SOL_MINT || o.quote_decimals!=9 || o.decimals>18 || o.token_raw<=0 || o.quote_raw<MIN { continue; }
        if o.ts_ms < SINCE || o.ts_ms >= UNTIL { late+=1; continue; }
        if o.ts_ms/3_600_000 != hour { backwards_hourblock+=1; }
        let pool = if o.protocol=="pump" && o.pool_id=="pump" { format!("pump:{}",o.mint) } else { o.pool_id.clone() };
        if pool=="pump-amm"||pool.is_empty(){continue;}
        series.entry((o.mint.clone(),pool,o.protocol.clone(),o.decimals,o.quote_decimals)).or_default()
          .push(R{key:(hour,line,o.op_index),t:o.ts_ms,q:o.quote_raw as u128,k:o.token_raw as u128});
      }
    }}
    eprintln!("hour {hour} series {}",series.len());
  }
  let mut out=vec![]; let mut nonmono=0u64;
  for (key,mut rs) in series { rs.sort_by_key(|r|r.key);
    for w in rs.windows(2){ if w[1].t<w[0].t {nonmono+=1;} }
    let n=rs.len(); let big=i64::MAX;
    // er[a]/ef[a]: earliest end time of a qualifying pair whose start index >= a (span <= D)
    let mut er=vec![big;n+1]; let mut ef=vec![big;n+1];
    for a in (0..n).rev(){ er[a]=er[a+1]; ef[a]=ef[a+1];
      let mut j=a+1; while j<n && rs[j].t - rs[a].t <= D {
        if er[a]==er[a+1] && rise(&rs[a],&rs[j]) && rs[j].t<er[a] { er[a]=rs[j].t; }
        if fall(&rs[a],&rs[j]) && rs[j].t<ef[a] { ef[a]=rs[j].t; }
        if rise(&rs[a],&rs[j]) && rs[j].t<er[a] { er[a]=rs[j].t; }
        j+=1; } }
    if (0..n).any(|a| er[a]!=big && ef[a]!=big && er[a].max(ef[a]) - rs[a].t <= D) { out.push(key); }
  }
  out.sort();
  eprintln!("late {late} hour_mismatch {backwards_hourblock} nonmonotone {nonmono}");
  for k in &out { println!("{}\t{}\t{}\t{}", k.0,k.1,k.2,k.3); }
  eprintln!("MATCHES {}",out.len()); Ok(())
}
