// AP1 is the checked ITCH profile used by the standalone writer. Preserve the compressed streams,
// their total length, and the absolute start of every lane region. The
// 35-byte canonical schema becomes a 3-byte tag and 8 placement words.
use super::*;
#[cfg(feature = "full-fast")]
use lanes::full_fast::order_lane::Buckets;
use std::os::unix::fs::FileExt;

#[path = "placement_plan.rs"]
mod planner;

pub(super) const SCHEMA: &[u8] = br#"{"edges":"[[],[]]","format":"itch"}"#;
pub(super) const FLAG: usize = 1 << 31;
pub(super) const TAG: &[u8; 8] = b"BTIME027";
const MASK: usize = (1 << 30) - 1;
const N: usize = 8;
const PAGE: u64 = 16 * 1024;

pub(super) fn total(e: &[u8]) -> usize {
    word(&e[36..]) & !FLAG
}
pub(super) fn placed(e: &[u8]) -> bool {
    word(&e[36..]) & FLAG != 0
}

#[derive(Clone, Copy, Default)]
pub(super) struct Part {
    pub(super) rest: usize,
    pub(super) len: usize,
    pub(super) qty: usize,
    pub(super) bytes: usize,
}

fn parts(h: &[u8]) -> Result<[Part; N]> {
    check(h.len() == 64, "placement table")?;
    let mut at = 0;
    for b in h[..32].chunks_exact(4) {
        if word(b) >> 30 == 2 {
            at += word(b) & MASK;
        }
    }
    let mut early = 0;
    let mut out = [Part::default(); N];
    for (i, p) in out.iter_mut().enumerate() {
        let size = word(&h[32 + 4*i..]);
        let code = word(&h[4*i..]);
        let bytes = code & MASK;
        let mode = code >> 30;
        check(size <= MAX && mode <= 2 &&
              ((size == 4 && code == 0) || (bytes > 4 && size >= bytes + 28)),
              "invalid placed lane")?;
        let len = size - bytes;
        let qty = match mode {
            0 => at,
            1 => at + len,
            _ => { early += bytes; early - bytes }
        };
        *p = Part {rest: at + if mode == 0 { bytes } else { 0 }, len, qty, bytes};
        at += if mode == 2 { len } else { size };
    }
    check(at <= MAX, "placement extent")?;
    Ok(out)
}

pub(super) fn locate(h: &[u8], index: usize) -> Result<(usize,usize,usize,usize)> {
    let p = parts(h)?[index];
    Ok((p.rest, p.len, p.qty, p.bytes))
}

fn size(src: &[u8], at: usize) -> Result<usize> {
    src.get(at..at + 4).map(word).ok_or_else(|| invalid("short AP1 field"))
}

// Locate the point before the standalone quantity stream, after positions,
// dictionary and ticker IDs. The retained prefix includes the lane count.
fn split(src: &[u8]) -> Result<usize> {
    let count = size(src, 0)?;
    let k = size(src, 4)?;
    let nf = size(src, 8)?;
    check(count <= GROUP && k > 0 && k <= count && nf <= count, "AP1 counts")?;
    let mut pos = 12 + nf * 2;
    for _ in 0..3 {
        pos += 4 + size(src, pos)?;
    }
    check(pos < src.len(), "AP1 stream overflow")?;
    Ok(pos)
}

pub(super) fn pack(p: &[u8], n: usize, offset: u64) -> Result<Vec<u8>> {
    let d = directory(p, n)?;
    check(&p[18..d] == SCHEMA, "placement requires canonical indexed ITCH")?;
    let ts = word(&p[d+36..]);
    let map = word(&p[d+40..]);
    let h = d + 48 + ts + map;
    check(h+32+57 <= p.len(), "placement map bounds")?;
    let sizes = std::array::from_fn(|i| word(&p[h+i*4..]));
    let mut qty = [0; N];
    let mut cut = [0; N];
    let mut cur = h + 32;
    for (i, &s) in sizes.iter().enumerate() {
        let src = p.get(cur..cur+s).ok_or_else(|| invalid("lane bounds"))?;
        if size(src, 0)? != 0 {
            let at = split(src)?;
            let bytes = 4 + size(src, at)?;
            check(at+bytes+4+size(src, at+bytes)? == s, "AP1 price extent")?;
            cut[i] = at;
            qty[i] = bytes;
        } else {
            check(s == 4, "invalid empty bucket")?;
        }
        cur += s;
    }
    check(cur+57 <= p.len(), "AP1 lane bounds")?;
    let plan = planner::choose(offset + (h+32) as u64, sizes, qty);
    let mut out = Vec::with_capacity(p.len());
    out.extend_from_slice(&p[..18]);
    out[8] = 27;
    put(&mut out[10..], 3);
    out.extend_from_slice(b"AP1");
    out.extend_from_slice(&p[d..h]);
    put(&mut out[21+40..], map+32);
    put(&mut out[21+44..], p.len()-69);
    for i in 0..N {
        out.extend_from_slice(&((qty[i] as u32) | ((plan[i] as u32) << 30)).to_le_bytes());
    }
    out.extend_from_slice(&p[h..h+32]);
    let locs = parts(&out[h-32..h+32])?;
    out.resize(cur, 0);
    let mut from = h+32;
    let dst = &mut out[from..];
    for (i, a) in locs.iter().enumerate() {
        let b = &p[from..from+sizes[i]];
        let r = &mut dst[a.rest..a.rest+a.len];
        if a.bytes == 0 {
            r.copy_from_slice(b);
        } else {
            let t = cut[i];
            r[..t].copy_from_slice(&b[..t]);
            r[t..].copy_from_slice(&b[t+a.bytes..]);
            // Replace the old length word with a count. The checked map now
            // supplies the length so a scan can read quantities independently.
            dst[a.qty..a.qty+4].copy_from_slice(&b[..4]);
            dst[a.qty+4..a.qty+a.bytes].copy_from_slice(&b[t+4..t+a.bytes]);
        }
        from += b.len();
    }
    out.extend_from_slice(&p[cur..]);
    Ok(out)
}

fn header(p: &[u8], n: usize) -> Result<usize> {
    check(p.len() >= 101 && &p[..10] == b"BCOL0001\x1b\x08" &&
          word(&p[10..]) == 3 && word(&p[14..]) == 1 && &p[18..21] == b"AP1" &&
          word(&p[21..]) == n && word(&p[65..]) == p.len()-69, "AP1 prefix")?;
    let ts = word(&p[57..]);
    let map = word(&p[61..]);
    let h = 69+ts+map;
    check(map >= 32+20*n.div_ceil(4096) && h+32+57 <= p.len(), "AP1 map bounds")?;
    Ok(h)
}

// Validate both physical slices before any consumer uses a placed lane.
// The full reader, the directory builder and order projection share these
// bounds. A directory check needs no copy of the canonical payload.
pub(super) fn checked_parts(p: &[u8], n: usize) -> Result<(usize, [Part; N])> {
    let h = header(p,n)?;
    let locs = parts(&p[h-32..h+32])?;
    let lanes = &p[h+32..p.len()-57];
    for a in locs {
        let src = lanes.get(a.rest..a.rest+a.len).ok_or_else(|| invalid("AP1 bucket bounds"))?;
        if a.bytes == 0 {
            check(word(src) == 0, "AP1 empty lane")?;
        } else {
            let q = lanes.get(a.qty..a.qty+a.bytes).ok_or_else(|| invalid("AP1 quantity bounds"))?;
            let t = split(src)?;
            check(word(q) == word(src) && t+4+size(src,t)? == src.len(), "AP1 quantity placement")?;
        }
    }
    Ok((h, locs))
}

// AP1 separates quantities from the other fields of each ticker lane.
// Both full decoding and order projection can borrow the validated ranges.
#[cfg(feature = "full-fast")]
pub(super) fn columns(payload: &[u8], n: usize) -> Result<([&[u8]; 21], Buckets<'_>)> {
    let (h, parts) = checked_parts(payload, n)?;
    let mut cols = [&[][..]; 21];
    let t = 69 + word(&payload[57..]);
    cols[0] = &payload[69..t];
    cols[1] = &payload[t..h - 32];
    let (mut body, lengths) = payload[h..].split_at(payload.len() - h - 57);
    for (col, b) in cols[2..].iter_mut().zip(lengths.chunks_exact(3)) {
        let size = u32::from_le_bytes([b[0], b[1], b[2], 0]) as usize;
        (*col, body) = body
            .split_at_checked(size)
            .ok_or_else(|| invalid("AP1 column bounds"))?;
    }
    check(body.is_empty(), "AP1 trailing columns")?;
    let mut view = Buckets::default();
    let data = cols[2]
        .get(32..)
        .ok_or_else(|| invalid("AP1 order lanes"))?;
    let mut used = 0;
    for (i, a) in parts.iter().enumerate() {
        used += a.len + a.bytes;
        let src = data
            .get(a.rest..a.rest + a.len)
            .ok_or_else(|| invalid("AP1 bucket bounds"))?;
        let qty = data
            .get(a.qty..a.qty + a.bytes)
            .ok_or_else(|| invalid("AP1 quantity bounds"))?;
        view.lanes[i] = src;
        view.qty[i] = Some(qty);
    }
    check(used == data.len(), "AP1 lane sizes")?;
    Ok((cols, view))
}

pub(super) fn canonical(p: &[u8], n: usize) -> Result<Vec<u8>> {
    let (h, locs) = checked_parts(p,n)?;
    let lanes = &p[h+32..p.len()-57];
    let mut v = Vec::with_capacity(p.len());
    v.extend_from_slice(&p[..18]);
    v[8] = 26;
    put(&mut v[10..], SCHEMA.len());
    v.extend_from_slice(SCHEMA);
    v.extend_from_slice(&p[21..h-32]);
    put(&mut v[93..], word(&p[61..])-32);
    put(&mut v[97..], p.len()-101);
    v.extend_from_slice(&p[h..h+32]);
    for a in locs {
        let src = &lanes[a.rest..a.rest+a.len];
        if a.bytes == 0 {
            v.extend_from_slice(src);
        } else {
            let q = &lanes[a.qty..a.qty+a.bytes];
            let t = split(src)?;
            v.extend_from_slice(&src[..t]);
            v.extend_from_slice(&((q.len()-4) as u32).to_le_bytes());
            v.extend_from_slice(&q[4..]);
            v.extend_from_slice(&src[t..]);
        }
    }
    check(v.len() <= p.len()-57, "AP1 trailer bounds")?;
    v.extend_from_slice(&p[v.len()..]);
    Ok(v)
}

pub(super) fn index_entry(p: &[u8], n: usize, offset: u64) -> Result<[u8; WIDTH]> {
    let (h, locs) = checked_parts(p,n)?;
    let mut e = [0; WIDTH];
    e[..16].copy_from_slice(&p[25..41]);
    put(&mut e[24..], n);
    let ts = word(&p[57..]);
    put(&mut e[28..], ts);
    time_checksums(&mut e, p, n, 69, 69+ts)?;
    e[16..24].copy_from_slice(&(offset+69).to_le_bytes());
    put(&mut e[32..], word(&p[61..]));
    put(&mut e[36..], word(&p[65..]) | FLAG);
    put(&mut e[40..], crc(&p[69+word(&p[57..])..h+32], &[]) as usize);
    let b = &p[h+32..];
    let mut all = Vec::new();
    for (i,a) in locs.iter().enumerate() {
        let r = &b[a.rest..a.rest+a.len];
        let q = &b[a.qty..a.qty+a.bytes];
        all.extend_from_slice(q);
        let c = if a.qty < a.rest {crc(q,r)} else {crc(r,q)};
        put(&mut e[44+4*i..], c as usize);
    }
    put(&mut e[140..], crc(&all,&[]) as usize);
    Ok(e)
}

pub(super) fn repack(src: &str, dst: &str) -> Result<serde_json::Value> {
    let mut source = open(src)?;
    publish(dst, |f| {
        let t = Instant::now();
        f.write_all(HEADER)?;
        let mut offset = HEADER.len() as u64;
        let mut dir = Vec::new();
        let input = records(&mut source, true, false, |mut head, p| {
            let n = word(&head[4..]);
            let q = if n < 8 { p } else {
                let q = pack(&p,n,offset+24)?;
                check(canonical(&q,n)? == p, "placement changed compressed fields")?;
                q
            };
            dir.extend(entry(&q,n,offset+24)?);
            let c = crc(&head[..20],&q);
            put(&mut head[20..], c as usize);
            f.write_all(&head)?;
            f.write_all(&q)?;
            offset += 24 + q.len() as u64;
            Ok(())
        })?;
        check(source.fill_buf()?.is_empty(), "expected a single indexed segment")?;
        let end = finish(&dir,offset)?;
        write_group(f,dir.len()/WIDTH,0,&[],&end)?;
        f.sync_all()?;
        let ns=t.elapsed().as_nanos() as u64;
        check(input["archive_bytes"] == f.metadata()?.len(), "placement changed size")?;
        f.rewind()?;
        let mut proof = scan(&mut BufReader::new(f),true,None,&mut io::sink())?;
        proof["placement_ns"]=json!(ns);
        Ok(proof)
    })
}

// Coalesce only ranges sharing a page or on adjacent pages. The full
// selection is bounded by validated directory extents before issuing hints.
#[derive(Clone, Copy, Default)]
struct Span { start: usize, end: usize }
#[derive(Clone, Copy, Default)]
struct Plan {
    base: u64,
    lanes: [Part; N],
    reads: [Span; N],
    n: usize,
}

fn plan(file: &File, e: &[u8], map: &mut Vec<u8>) -> Result<Plan> {
    let ts = word(&e[28..]);
    let index = word(&e[32..]);
    check(index >= 32 && placed(e), "expected placement map")?;
    let at = u64le(&e[16..]) + ts as u64;
    map.resize(index+32,0);
    file.read_exact_at(map,at)?;
    check(crc(map,&[]) as usize == word(&e[40..]), "placement map checksum")?;
    let base = at + map.len() as u64;
    let lanes = parts(&map[index-32..])?;
    let extent: usize = lanes.iter().map(|a| a.len+a.bytes).sum();
    check(ts+map.len()+extent+57 <= total(e), "placement plan extent")?;
    let mut p = Plan {base, lanes, ..Plan::default()};
    for a in lanes {
        if a.bytes == 0 {continue}
        let b = Span {start:a.qty,end:a.qty+a.bytes};
        let mut i = p.n;
        while i > 0 && p.reads[i-1].start > b.start {
            p.reads[i] = p.reads[i-1];
            i-=1;
        }
        p.reads[i]=b;
        p.n+=1;
    }
    let mut n=0;
    for i in 0..p.n {
        let b=p.reads[i];
        if n>0 && (base+b.start as u64)/PAGE <= (base+p.reads[n-1].end as u64-1)/PAGE+1 {
            p.reads[n-1].end=b.end;
        } else {
            p.reads[n]=b;
            n+=1;
        }
    }
    p.n=n;
    for b in &p.reads[..n] {
        advise(Some(file),base+b.start as u64,b.end-b.start);
    }
    Ok(p)
}

pub(super) fn project(file:&File, dir:&[u8]) -> Result<(u128,usize)> {
    const LEAD:usize=8;
    let mut plans=[Plan::default();LEAD];
    let mut map=Vec::new();
    let mut data=Vec::new();
    let mut ordered=Vec::new();
    let mut scratch=vec![0u32; GROUP];
    let mut sum=0u128;
    let mut rows=0usize;
    let count=dir.len()/WIDTH;
    let get=|i:usize| &dir[i*WIDTH..(i+1)*WIDTH];
    for step in 0..count+2*LEAD {
        if step<count {
            let e=get(step);
            if placed(e) {
                advise(Some(file),u64le(&e[16..])+word(&e[28..]) as u64,word(&e[32..])+32);
            }
        }
        let cur=plans[step%LEAD];
        if (LEAD..count+LEAD).contains(&step) {
            let e=get(step-LEAD);
            if word(&e[24..])>=8 {
                plans[step%LEAD]=plan(file,e,&mut map)?;
            }
        }
        if step<2*LEAD {continue}
        let i=step-2*LEAD;
        let e=get(i);
        let n=word(&e[24..]);
        rows+=n;
        if n<8 {
            let at=u64le(&e[16..]);
            let mut h=[0;24];
            file.read_exact_at(&mut h,at-24)?;
            let mut p=vec![0;word(&e[28..])];
            file.read_exact_at(&mut p,at)?;
            check(word(&h)==i && word(&h[4..])==n && word(&h[12..])==p.len()
                && crc(&p,&[]) as usize==word(&e[40..]),"bad literal")?;
            sum+=u128::from(projection::block_sum(Job { p,n,check:Some(h) },&mut scratch)?);
            continue;
        }
        for s in &cur.reads[..cur.n] {
            if data.len()<s.end {data.resize(s.end,0)}
            file.read_exact_at(&mut data[s.start..s.end],cur.base+s.start as u64)?;
        }
        ordered.clear();
        for a in &cur.lanes {
            if a.bytes!=0 {
                ordered.extend_from_slice(&data[a.qty..a.qty+a.bytes]);
            }
        }
        check(crc(&ordered,&[]) as usize==word(&e[140..]),"quantity checksum")?;
        let mut remaining=n;
        for a in &cur.lanes {
            if a.bytes==0 {continue}
            let q=&data[a.qty..a.qty+a.bytes];
            let m=word(q);
            check(m>0 && m<=remaining,"quantity row count")?;
            remaining-=m;
            let dst=&mut scratch[..m];
            let progress=pco::standalone::simple_decompress_into(&q[4..],&mut *dst)
                .map_err(|_| invalid("bad quantity stream"))?;
            check(progress.finished && progress.n_processed==m,"incomplete quantities")?;
            sum+=u128::from(dst.iter().map(|&x|u64::from(x)).sum::<u64>());
        }
    }
    Ok((sum,rows))
}

#[cfg(all(test, feature = "full-fast"))]
#[test]
fn borrowed_ap1_matches_canonical_and_rejects_broken_ranges() {
    // One populated lane and seven empty ones. Exercise split references,
    // the highest possible locate and then a group with a shorter history.
    for locate in [u16::MAX, 1, 0] {
        let n = 4097;
        let mut raw = Vec::new();
        for i in 0..n {
            let add = i % 2 == 0;
            raw.extend(if add { [0, 40, b'F'] } else { [0, 19, b'D'] });
            raw.extend(locate.to_be_bytes());
            raw.extend((i as u16).to_be_bytes());
            raw.extend_from_slice(&((i ^ 3) as u64).to_be_bytes()[2..]);
            raw.extend((i as u64 / 2 + 1).to_be_bytes());
            if add {
                raw.push(b'B');
                raw.extend((i as u32).to_be_bytes());
                raw.extend(b"TEST    ");
                raw.extend((9999 + i as u32).to_be_bytes());
                raw.extend(b"UNIT");
            }
        }
        let source = input::aligned(&raw, n, GROUP);
        let p = codec::encode(&source, "fusion-pco8");
        let mut placed = pack(&p, n, 36).unwrap();
        let decoded = typed(placed.clone(), n).unwrap();
        assert_eq!(decoded, typed(canonical(&placed, n).unwrap(), n).unwrap());
        assert_eq!(decoded, source[0]);
        assert_eq!(input::rebuild(&decoded), raw);

        let (h, locs) = checked_parts(&placed, n).unwrap();
        let a = locs.iter().find(|a| a.bytes != 0).unwrap();
        placed[h + 32 + a.qty] ^= 1;
        assert!(typed(placed, n).is_err());
    }
}
