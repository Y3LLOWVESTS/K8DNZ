#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2c/context.rs"]
mod context;

use context::{Context, Pair};
use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::wave_b_field::WaveBField;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};

const H: usize = 128;
const MAX: usize = 65_536;
const HEADER: usize = 9;
const TAG: usize = 16;
const MAGIC: &[u8; 4] = b"K8Q1";
const DOMAIN: &[u8] = b"K8DNZ-REVIEW-K8Q1";
type R<T> = Result<T, String>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode { Raw = 0, Numeric = 1, Pair = 2, Gamma = 3, Q0Numeric = 4, Q0Pair = 5 }
impl Mode {
    fn parse(s: &str) -> R<Self> {
        match s {
            "numeric" => Ok(Self::Numeric), "pair" => Ok(Self::Pair),
            "gamma" => Ok(Self::Gamma), "q0-numeric" => Ok(Self::Q0Numeric),
            "q0-pair" => Ok(Self::Q0Pair), _ => Err("unknown encode mode".into()),
        }
    }
    fn from_byte(b: u8) -> R<Self> {
        match b { 0 => Ok(Self::Raw), 1 => Ok(Self::Numeric), 2 => Ok(Self::Pair),
            3 => Ok(Self::Gamma), 4 => Ok(Self::Q0Numeric), 5 => Ok(Self::Q0Pair),
            _ => Err("invalid packet mode".into()) }
    }
    fn uses_pairs(self) -> bool { matches!(self, Self::Pair | Self::Q0Pair) }
    fn q0(self) -> bool { matches!(self, Self::Q0Numeric | Self::Q0Pair) }
}

#[derive(Default)]
struct Bits { bytes: Vec<u8>, len: usize }
impl Bits {
    fn put(&mut self, v: u128, n: u32) {
        for i in (0..n).rev() {
            if self.len % 8 == 0 { self.bytes.push(0); }
            let pos = self.len % 8;
            *self.bytes.last_mut().unwrap() |= (((v >> i) & 1) as u8) << (7-pos);
            self.len += 1;
        }
    }
    fn gamma(&mut self, v: usize) {
        assert!(v > 0);
        let n = usize::BITS - v.leading_zeros();
        self.put(0, n-1);
        self.put(v as u128, n);
    }
}
struct Reader<'a> { bytes: &'a [u8], pos: usize }
impl<'a> Reader<'a> {
    fn get(&mut self, n: u32) -> R<u128> {
        if n > 128 || self.pos + n as usize > self.bytes.len()*8 {
            return Err("truncated bitstream".into());
        }
        let mut v = 0;
        for _ in 0..n {
            v = (v << 1) | ((self.bytes[self.pos/8] >> (7-self.pos%8)) & 1) as u128;
            self.pos += 1;
        }
        Ok(v)
    }
    fn gamma(&mut self, max: usize) -> R<usize> {
        let limit = usize::BITS - max.leading_zeros();
        let mut z = 0;
        while self.get(1)? == 0 {
            z += 1;
            if z >= limit { return Err("gamma exceeds bound".into()); }
        }
        let v = (1usize << z) | self.get(z)? as usize;
        if v > max { return Err("gamma exceeds bound".into()); }
        Ok(v)
    }
    fn finish(&mut self) -> R<()> {
        let left = self.bytes.len()*8-self.pos;
        if left >= 8 || self.get(left as u32)? != 0 { return Err("noncanonical tail padding".into()); }
        Ok(())
    }
}

struct Binomial { c: Vec<Vec<u128>> }
impl Binomial {
    fn new() -> Self {
        let mut c = vec![vec![0u128; H+1]; H+1];
        for n in 0..=H {
            c[n][0] = 1;
            for k in 1..=n { c[n][k] = c[n-1][k-1].checked_add(c[n-1][k]).unwrap(); }
        }
        Self { c }
    }
    fn width(&self, n: usize, k: usize) -> u32 { 128-(self.c[n][k]-1).leading_zeros() }
    fn rank(&self, selected: &[usize]) -> u128 {
        selected.iter().enumerate().map(|(j,&i)| self.c[i][j+1]).sum()
    }
    fn unrank(&self, n: usize, k: usize, mut rank: u128) -> R<Vec<usize>> {
        if k > n || rank >= self.c[n][k] { return Err("subset rank out of range".into()); }
        let mut upper = n;
        let mut out = vec![0; k];
        for j in (1..=k).rev() {
            let mut x = upper-1;
            while self.c[x][j] > rank { x -= 1; }
            if x+1 < j { return Err("invalid colex digit".into()); }
            out[j-1] = x;
            rank -= self.c[x][j];
            upper = x;
        }
        if rank != 0 { return Err("colex remainder".into()); }
        Ok(out)
    }
}
fn mask_write(w: &mut Bits, mask: &[bool], c: &Binomial) {
    let n = mask.len();
    let m = mask.iter().filter(|&&x| x).count();
    if m == 0 { w.put(0,2); return; }
    if m == n { w.put(1,2); return; }
    let polarity = m > n-m;
    let k = m.min(n-m);
    let sparse = 1 + (2*(usize::BITS-1-k.leading_zeros())+1) + c.width(n,k);
    if sparse as usize >= n {
        w.put(2,2);
        for &b in mask { w.put(b as u128,1); }
    } else {
        w.put(3,2); w.put(polarity as u128,1); w.gamma(k);
        let selected: Vec<_> = mask.iter().enumerate().filter_map(|(i,&v)| (v != polarity).then_some(i)).collect();
        w.put(c.rank(&selected),c.width(n,k));
    }
}
fn mask_read(r: &mut Reader<'_>, n: usize, c: &Binomial) -> R<Vec<bool>> {
    match r.get(2)? {
        0 => Ok(vec![false;n]), 1 => Ok(vec![true;n]),
        2 => (0..n).map(|_| Ok(r.get(1)? != 0)).collect(),
        3 => {
            if n < 2 { return Err("invalid sparse mask length".into()); }
            let polarity = r.get(1)? != 0;
            let k = r.gamma(n/2)?;
            let rank = r.get(c.width(n,k))?;
            let mut mask = vec![polarity;n];
            for i in c.unrank(n,k,rank)? { mask[i] = !polarity; }
            Ok(mask)
        }
        _ => unreachable!(),
    }
}

fn hue([r,g,b]: [u8;3]) -> R<u16> {
    let (r,g,b) = (r as u16,g as u16,b as u16);
    let h = if r == 255 && b == 0 { g }
        else if g == 255 && b == 0 { 510-r }
        else if g == 255 && r == 0 { 510+b }
        else if b == 255 && r == 0 { 1020-g }
        else if b == 255 && g == 0 { 1020+r }
        else if r == 255 && g == 0 { 1530-b }
        else { return Err("pair is not on saturated rim wheel".into()); };
    Ok(h % 1530)
}
fn key(p: Pair) -> R<(u16,Pair)> {
    let a = hue([p[0],p[1],p[2]])?;
    let c = hue([p[3],p[4],p[5]])?;
    Ok(((a+1530-c)%1530,p))
}
struct Palette { maps: Vec<Vec<usize>> }
impl Palette {
    fn new(mode: Mode) -> R<Self> {
        let keys = if mode.uses_pairs() {
            let pairs = Context::new(RecipeId::FixedV1, WaveBField::Triangle2, 0, H)?.generate()?;
            if pairs.len() != H { return Err("short palette".into()); }
            let mut unique = pairs.clone(); unique.sort_unstable(); unique.dedup();
            if unique.len() != H { return Err("duplicate palette pair".into()); }
            pairs.into_iter().map(key).collect::<R<Vec<_>>>()?
        } else { Vec::new() };
        let mut maps = vec![Vec::new()];
        for n in 1..=H {
            let mut order: Vec<_> = (0..n).collect();
            if mode.uses_pairs() { order.sort_unstable_by_key(|&i| keys[i]); }
            let mut map = vec![0;n];
            for (rank, &emission) in order.iter().enumerate() { map[emission] = rank; }
            maps.push(map);
        }
        Ok(Self { maps })
    }
    fn write(&self, w: &mut Bits, logical: &[bool], c: &Binomial) {
        let physical: Vec<_> = self.maps[logical.len()].iter().map(|&i| logical[i]).collect();
        mask_write(w,&physical,c);
    }
    fn read(&self, r: &mut Reader<'_>, n: usize, c: &Binomial) -> R<Vec<bool>> {
        let physical = mask_read(r,n,c)?;
        let mut logical = vec![false;n];
        for (e,&i) in self.maps[n].iter().enumerate() { logical[i] = physical[e]; }
        Ok(logical)
    }
}

#[derive(Default)]
struct History { followers: HashMap<(usize,u32),Vec<u8>> }
impl History {
    fn keys(prefix: &[u8]) -> Vec<(usize,u32)> {
        let mut keys = vec![(0,0)];
        let mut k = 0u32;
        for n in 1..=3.min(prefix.len()) {
            k |= (prefix[prefix.len()-n] as u32) << (8*(n-1));
            keys.push((n,k));
        }
        keys
    }
    fn order(&self, prefix: &[u8]) -> [u8;256] {
        let mut seen = [false;256]; let mut order = [0;256]; let mut n = 0;
        for k in Self::keys(prefix).into_iter().rev() {
            if let Some(list) = self.followers.get(&k) {
                for &v in list {
                    if !seen[v as usize] { seen[v as usize]=true; order[n]=v; n+=1; }
                }
            }
        }
        for v in 0..=255u8 { if !seen[v as usize] { order[n]=v; n+=1; } }
        order
    }
    fn update(&mut self, prefix: &[u8], v: u8) {
        for k in Self::keys(prefix) {
            let list = self.followers.entry(k).or_default();
            if let Some(i) = list.iter().position(|&x| x==v) { list.remove(i); }
            list.insert(0,v);
        }
    }
}
fn ranks(src: &[u8]) -> Vec<u8> {
    let mut h = History::default(); let mut out = Vec::with_capacity(src.len());
    for (i,&b) in src.iter().enumerate() {
        out.push(h.order(&src[..i]).iter().position(|&x| x==b).unwrap() as u8);
        h.update(&src[..i],b);
    }
    out
}
fn invert_ranks(ranks: &[u8]) -> Vec<u8> {
    let mut h = History::default(); let mut out = Vec::with_capacity(ranks.len());
    for &r in ranks {
        let b = h.order(&out)[r as usize]; h.update(&out,b); out.push(b);
    }
    out
}
fn planes_write(w: &mut Bits, values: &[u8], p: &Palette, c: &Binomial) {
    for bit in (0..8).rev() {
        let mask: Vec<_> = values.iter().map(|&v| v & (1<<bit) != 0).collect();
        p.write(w,&mask,c);
    }
}
fn planes_read(r: &mut Reader<'_>, n: usize, p: &Palette, c: &Binomial) -> R<Vec<u8>> {
    let mut values = vec![0;n];
    for bit in (0..8).rev() {
        for (v,b) in values.iter_mut().zip(p.read(r,n,c)?) { if b { *v |= 1<<bit; } }
    }
    Ok(values)
}
fn body_encode(src: &[u8], mode: Mode) -> R<Bits> {
    let p = Palette::new(mode)?; let c = Binomial::new(); let mut w = Bits::default();
    for block in ranks(src).chunks(H) {
        if mode.q0() { planes_write(&mut w,block,&p,&c); continue; }
        let mask: Vec<_> = block.iter().map(|&v| v != 0).collect();
        p.write(&mut w,&mask,&c);
        let tail: Vec<_> = block.iter().copied().filter(|&v| v != 0).collect();
        if tail.is_empty() { continue; }
        if mode == Mode::Gamma {
            for v in tail { w.gamma(v as usize); }
        } else {
            let shifted: Vec<_> = tail.into_iter().map(|v| v-1).collect();
            planes_write(&mut w,&shifted,&p,&c);
        }
    }
    Ok(w)
}
fn body_decode(body: &[u8], n: usize, mode: Mode) -> R<Vec<u8>> {
    let p = Palette::new(mode)?; let c = Binomial::new();
    let mut r = Reader { bytes: body, pos: 0 }; let mut ranks = Vec::with_capacity(n);
    while ranks.len() < n {
        let h = H.min(n-ranks.len());
        if mode.q0() { ranks.extend(planes_read(&mut r,h,&p,&c)?); continue; }
        let mask = p.read(&mut r,h,&c)?;
        let q = mask.iter().filter(|&&v| v).count();
        let tail: Vec<u8> = if q == 0 { Vec::new() }
            else if mode == Mode::Gamma { (0..q).map(|_| Ok(r.gamma(255)? as u8)).collect::<R<_>>()? }
            else { planes_read(&mut r,q,&p,&c)?.into_iter().map(|v| v.checked_add(1).ok_or_else(|| "invalid shifted exception".to_string())).collect::<R<_>>()? };
        let mut it = tail.into_iter();
        for b in mask { ranks.push(if b { it.next().ok_or("missing exception")? } else { 0 }); }
        if it.next().is_some() { return Err("extra exception".into()); }
    }
    r.finish()?;
    Ok(invert_ranks(&ranks))
}

fn digest(packet: &[u8], src: &[u8]) -> [u8;TAG] {
    let mut h = blake3::Hasher::new(); h.update(DOMAIN); h.update(packet); h.update(src);
    let mut tag = [0;TAG]; tag.copy_from_slice(&h.finalize().as_bytes()[..TAG]); tag
}
struct Encoded { packet: Vec<u8>, mode: Mode, bits: usize, candidate_bits: usize }
fn encode(src: &[u8], requested: Mode) -> R<Encoded> {
    if src.is_empty() || src.len() > MAX { return Err("source length outside 1..=65536".into()); }
    let coded = body_encode(src,requested)?;
    let candidate_bits = coded.len;
    let (mode,body,bits) = if coded.bytes.len() >= src.len() { (Mode::Raw,src.to_vec(),src.len()*8) }
        else { (requested,coded.bytes,coded.len) };
    let mut packet = Vec::with_capacity(HEADER+body.len()+TAG);
    packet.extend(MAGIC); packet.push(mode as u8); packet.extend((src.len() as u32).to_be_bytes()); packet.extend(body);
    let tag = digest(&packet,src); packet.extend(tag);
    Ok(Encoded { packet,mode,bits,candidate_bits })
}
fn decode(packet: &[u8]) -> R<Vec<u8>> {
    if packet.len() < HEADER+TAG || packet.len() > MAX+HEADER+TAG || &packet[..4] != MAGIC { return Err("bad packet header or size".into()); }
    let mode = Mode::from_byte(packet[4])?;
    let n = u32::from_be_bytes(packet[5..9].try_into().unwrap()) as usize;
    if n == 0 || n > MAX { return Err("bad decoded length".into()); }
    let end = packet.len()-TAG; let body = &packet[HEADER..end];
    let src = if mode == Mode::Raw {
        if body.len() != n { return Err("bad raw length".into()); } body.to_vec()
    } else {
        if body.len() >= n { return Err("noncanonical coded length".into()); }
        body_decode(body,n,mode)?
    };
    if digest(&packet[..end],&src).as_slice() != &packet[end..] { return Err("integrity mismatch".into()); }
    if mode != Mode::Raw && encode(&src,mode)?.packet.as_slice() != packet { return Err("noncanonical coded packet".into()); }
    Ok(src)
}
fn read_limited(path: &str, limit: usize) -> R<Vec<u8>> {
    let f = File::open(path).map_err(|e| e.to_string())?;
    let mut out = Vec::new(); f.take((limit+1) as u64).read_to_end(&mut out).map_err(|e| e.to_string())?;
    if out.len() > limit { return Err("input exceeds limit".into()); } Ok(out)
}
fn write_new(path: &str, bytes: &[u8]) -> R<()> {
    let mut f = OpenOptions::new().write(true).create_new(true).open(path).map_err(|e| e.to_string())?;
    f.write_all(bytes).map_err(|e| e.to_string())?; f.flush().map_err(|e| e.to_string())
}
fn run() -> R<()> {
    let a: Vec<String> = std::env::args().collect();
    match a.get(1).map(String::as_str) {
        Some("encode") if a.len() == 5 => {
            let mode = Mode::parse(&a[2])?; let src = read_limited(&a[3],MAX)?;
            let e = encode(&src,mode)?;
            let body_bytes = e.packet.len()-HEADER-TAG;
            write_new(&a[4],&e.packet)?;
            println!("requested={mode:?} mode={:?} source_bytes={} candidate_bits={} body_bits={} padding_bits={} header_bytes={} body_bytes={} tag_bytes={} total_bytes={}",e.mode,src.len(),e.candidate_bits,e.bits,body_bytes*8-e.bits,HEADER,body_bytes,TAG,e.packet.len());
        }
        Some("decode") if a.len() == 4 => {
            let packet = read_limited(&a[2],MAX+HEADER+TAG)?; let src = decode(&packet)?;
            write_new(&a[3],&src)?; println!("verified_bytes={}",src.len());
        }
        _ => return Err("usage: vision_m8_conditional encode pair|numeric|gamma|q0-pair|q0-numeric IN OUT; or decode PACKET OUT".into()),
    }
    Ok(())
}
fn main() { if let Err(e) = run() { eprintln!("error: {e}"); std::process::exit(1); } }
