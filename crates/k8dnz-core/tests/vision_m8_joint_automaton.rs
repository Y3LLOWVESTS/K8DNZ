#[path = "../../../docs/vision-evidence-m8/m8.3b/joint_automaton.rs"]
mod joint_automaton;
#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.3a/joint_union.rs"]
mod joint_union;
#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2b/output_rank.rs"]
mod output_rank;
#[allow(dead_code)]
#[path = "../../../docs/vision-evidence-m8/m8.2c/selector.rs"]
mod selector;
#[path = "../../../docs/vision-evidence-m8/m8.2c/context.rs"]
mod context;

use std::collections::{BTreeMap, BTreeSet};
use joint_automaton::{choose, Counts, Error, JointAutomaton, Limits};
use joint_union::JointIndex;
use context::{Context, Pair};
use output_rank::OutputIndex;
use selector::SelectorLayout;
use k8dnz_core::vision::{MotionEvent, VisionMachine};
use k8dnz_core::vision::math::{descriptor::RecipeId, WaveBSequenceIndex};
use k8dnz_core::vision::wave_b_field::WaveBField;

const SEEDS: [u32; 9] = [0, 1, 0xffff, 0x10000, 0x12345678, 0x7fffffff, 0x80000000, 0x80008000, u32::MAX];
const RECIPES: [RecipeId; 2] = [RecipeId::FixedV1, RecipeId::ShiftedV1];
fn idx<T: Copy + Ord>(sources: &[(u32, Vec<T>)], m: usize) -> JointAutomaton<T> {
    JointAutomaton::new(sources, m, Limits::default()).unwrap()
}
fn binary(mask: usize, n: usize) -> Vec<u8> {
    (0..n).map(|i| ((mask >> i) & 1) as u8).collect()
}
fn compare(sources: &[(u32, Vec<u8>)], m: usize) -> usize {
    let oracle = JointIndex::new(sources, m).unwrap();
    let a = idx(sources, m);
    let mut reversed = sources.to_vec();
    reversed.reverse();
    let b = idx(&reversed, m);
    let s = oracle.stats();
    assert_eq!(a.counts(), Counts { distinct: s.distinct_outputs, shared: s.shared_outputs });
    assert_eq!(a.counts(), b.counts());
    let layout = SelectorLayout::new(s.distinct_outputs).unwrap();
    for (rank, entry) in oracle.entries().iter().enumerate() {
        let r = rank as u128;
        assert_eq!(a.rank(&entry.output), Ok(r));
        assert_eq!(b.rank(&entry.output), Ok(r));
        let bytes = layout.encode(r).unwrap();
        let decoded = a.unrank(layout.decode(&bytes).unwrap()).unwrap();
        assert_eq!(decoded.output, entry.output);
        assert_eq!(decoded.witnesses, entry.witnesses);
        assert_eq!(decoded.canonical(), entry.canonical());
        assert_eq!(decoded, b.unrank(r).unwrap());
    }
    assert_eq!(a.unrank(s.distinct_outputs), Err(Error::RankOutOfRange));
    for t in 0..(1usize << m) {
        let target = binary(t, m);
        assert_eq!(a.rank(&target).ok(), oracle.rank(&target));
        assert_eq!(b.rank(&target).ok(), oracle.rank(&target));
    }
    1usize << m
}

#[test]
fn exhaustive_binary() {
    let mut domains = 0;
    let mut targets = 0;
    for h in 0..=4 {
        let limit = 1usize << h;
        for a in 0..limit {
            for b in 0..limit {
                let s = [(9, binary(a,h)), (2, binary(b,h))];
                for m in 0..=h { targets += compare(&s,m); domains += 1; }
                if h <= 3 {
                    for c in 0..limit {
                        let s = [(9,binary(a,h)),(2,binary(b,h)),(5,binary(c,h))];
                        for m in 0..=h { targets += compare(&s,m); domains += 1; }
                    }
                }
            }
        }
    }
    assert_eq!((domains, targets), (3850, 17174));
    println!("\nM83B_SMALL_DOMAINS={domains}\nM83B_SMALL_TARGETS={targets}");
}

// Independent intersection method: count ordered common chains, then
// invert the subset lattice to count outputs with exact seed support.
// This oracle is deliberately limited to streams with no repeated symbols.
fn intersection_counts<T: Copy + Ord>(sources: &[(u32, Vec<T>)], m: usize) -> Counts {
    let n = sources.len();
    let positions: Vec<BTreeMap<T,usize>> = sources.iter().map(|(_, stream)| {
        let map: BTreeMap<_,_> = stream.iter().copied().enumerate().map(|(i,x)|(x,i)).collect();
        assert_eq!(map.len(), stream.len(), "intersection oracle requires unique symbols");
        map
    }).collect();
    let mut e = vec![0u128; 1usize << n];
    for mask in 1..e.len() {
        if m == 0 { e[mask] = 1; continue; }
        let ids: Vec<_> = (0..n).filter(|i| mask & (1usize << i) != 0).collect();
        let first = ids[0];
        let common: Vec<Vec<usize>> = sources[first].1.iter().filter_map(|x| {
            ids.iter().map(|&i| positions[i].get(x).copied()).collect::<Option<Vec<_>>>()
        }).collect();
        let k = common.len();
        if k < m { continue; }
        if ids.len() == 1 || common.windows(2).all(|w| w[0].iter().zip(&w[1]).all(|(a,b)| a < b)) {
            e[mask] = choose(k,m).unwrap(); continue;
        }
        let pred: Vec<Vec<usize>> = (0..k).map(|j| (0..j).filter(|&i| common[i].iter().zip(&common[j]).all(|(a,b)| a < b)).collect()).collect();
        let mut dp = vec![1u128;k];
        for _ in 1..m {
            dp = pred.iter().map(|p| p.iter().try_fold(0u128, |acc,&i| acc.checked_add(dp[i])).unwrap()).collect();
        }
        e[mask] = dp.into_iter().try_fold(0u128, u128::checked_add).unwrap();
    }
    for bit in 0..n {
        for mask in 1..e.len() {
            if mask & (1usize << bit) == 0 {
                e[mask] = e[mask].checked_sub(e[mask | (1usize << bit)]).unwrap();
            }
        }
    }
    let mut result = Counts::default();
    for (mask,&count) in e.iter().enumerate().skip(1) {
        result.distinct = result.distinct.checked_add(count).unwrap();
        if mask.count_ones() > 1 { result.shared = result.shared.checked_add(count).unwrap(); }
    }
    result
}

#[test]
fn independent_ordered_intersections() {
    let streams = [b"abc",b"bcd",b"cda",b"dab",b"cba",b"dcb",b"adc",b"bad"];
    let mut checked = 0;
    for a in streams { for b in streams { for c in streams {
        let s = [(9,a.to_vec()),(2,b.to_vec()),(5,c.to_vec())];
        for m in 0..=3 {
            assert_eq!(idx(&s,m).counts(), intersection_counts(&s,m));
            checked += 1;
        }
    }}}
    assert_eq!(checked,2048);
    println!("\nM83B_INTERSECTION_CONTROLS={checked}");
}

#[test]
fn boundaries_and_overflow() {
    let l = Limits::default();
    assert_eq!(JointAutomaton::<u8>::new(&[],0,l).err(),Some(Error::EmptySeeds));
    assert_eq!(JointAutomaton::new(&[(1,vec![1]),(1,vec![2])],1,l).err(),Some(Error::DuplicateSeed));
    assert_eq!(JointAutomaton::new(&[(1,vec![1]),(2,vec![2,3])],1,l).err(),Some(Error::UnequalHorizons));
    assert_eq!(JointAutomaton::new(&[(1,vec![1;129])],1,l).err(),Some(Error::Horizon));
    assert_eq!(JointAutomaton::new(&[(1,vec![1])],2,l).err(),Some(Error::Selection));
    assert_eq!(JointAutomaton::new(&(0..17).map(|s|(s,vec![1])).collect::<Vec<_>>(),1,l).err(),Some(Error::TooManySeeds));
    let s = [(1,vec![0,1]),(2,vec![2,3])];
    assert_eq!(idx(&s,2).rank(&[0,3]),Err(Error::Unreachable));
    assert_eq!(JointAutomaton::new(&s,1,Limits{states:0,positions:100}).err(),Some(Error::StateLimit));
    assert_eq!(JointAutomaton::new(&s,1,Limits{states:100,positions:0}).err(),Some(Error::PositionLimit));
    assert_eq!(idx(&s,1).counts().distinct,4);
    let one = idx(&[(1,vec![0;128]),(2,vec![0;128])],64);
    assert_eq!(one.counts(),Counts{distinct:1,shared:1});
    let disjoint: Vec<_> = (0..16u32).map(|s|(s,(0..128).map(|j|s*128+j).collect())).collect();
    let c = choose(128,64).unwrap();
    assert_eq!(idx(&disjoint[..14],64).counts().distinct,c.checked_mul(14).unwrap());
    assert_eq!(JointAutomaton::new(&disjoint[..15],64,l).err(),Some(Error::Overflow));
    let identical: Vec<_> = (0..16u32).map(|s|(s,(0..128u32).collect())).collect();
    assert_eq!(idx(&identical,64).counts(),Counts{distinct:c,shared:c});
    assert!(c.checked_mul(16).is_none());
    let layout = SelectorLayout::new(5).unwrap();
    assert!(layout.decode(&[]).is_err());
    assert!(layout.decode(&[0,0]).is_err());
    assert!(layout.decode(&[0x80]).is_err());
    assert!(layout.decode(&[5]).is_err());
    assert_eq!(SelectorLayout::new(1).unwrap().encode(0).unwrap(),Vec::<u8>::new());
    println!("\nM83B_BOUNDARIES=PASS");
}

fn sources(recipe: RecipeId, field: WaveBField, h: usize) -> Vec<(u32, Vec<Pair>)> {
    SEEDS.iter().map(|&s| (s,Context::new(recipe,field,s,h).unwrap().generate().unwrap())).collect()
}
fn replay(recipe: RecipeId,field: WaveBField,h: usize, output: &[Pair], witnesses: &BTreeMap<u32,Vec<usize>>) {
    assert!(!witnesses.is_empty());
    for (&seed,schedule) in witnesses {
        assert_eq!(Context::new(recipe,field,seed,h).unwrap().replay(schedule).unwrap(),output);
    }
}

#[test]
fn historical_demo_and_rotation() {
    let recipe=RecipeId::FixedV1;
    let field=WaveBField::Triangle2;
    let s=sources(recipe,field,128);
    assert_eq!(&s[0].1[..64], &s[6].1[64..]);
    assert_eq!(&s[0].1[64..], &s[6].1[..64]);
    for (m, expected) in [(2,4032),(64,2),(65,0)] {
        assert_eq!(idx(&[s[0].clone(),s[6].clone()],m).counts().shared,expected);
    }
    let schedule: Vec<_> = (8..=128).step_by(8).collect();
    let target=Context::new(recipe,field,0,128).unwrap().replay(&schedule).unwrap();
    let a=idx(&s,16);
    assert_eq!(choose(128,16).unwrap()*9,840087190811359596600);
    assert_eq!(a.counts().distinct,484140640736051727985);
    assert_eq!(a.counts(),intersection_counts(&s,16));
    let r=a.rank(&target).unwrap();
    assert_eq!(r,287025560065507305718);
    let layout=SelectorLayout::new(a.counts().distinct).unwrap();
    assert_eq!((layout.bits(),layout.bytes()),(69,9));
    let encoded=layout.encode(r).unwrap();
    assert_eq!(encoded,[0x0f,0x8f,0x47,0xa2,0x27,0x2a,0x1b,0xa8,0xf6]);
    let d=idx(&s,16).unrank(layout.decode(&encoded).unwrap()).unwrap();
    assert_eq!(d.output,target);
    assert_eq!(d.witnesses.keys().copied().collect::<Vec<_>>(),[0,0x10000,0x80008000]);
    assert_eq!(d.canonical(),Some((0,schedule.as_slice())));
    replay(recipe,field,128,&d.output,&d.witnesses);
    let old=OutputIndex::new(&s[0].1).unwrap();
    let old_rank=old.rank(&target).unwrap().rank;
    assert_eq!(SelectorLayout::new(old.capacity(16)).unwrap().encode(old_rank).unwrap(),[0x02,0xea,0x1a,0x2c,0xa1,0x05,0x9d,0x63,0x10]);
    let wrong=OutputIndex::new(&s[1].1).unwrap();
    assert!(wrong.rank(&target).is_err());
    let wrong=wrong.unrank(16,old_rank).unwrap().output;
    let diff:Vec<_>=target.iter().flatten().zip(wrong.iter().flatten()).enumerate().filter_map(|(i,(a,b))|(a!=b).then_some(i+1)).collect();
    assert_eq!(diff,[24,72]);
    if let Some(path)=std::env::var_os("K8DNZ_M83B_DEMO_OUT") {
        std::fs::write(path,d.output.iter().flatten().copied().collect::<Vec<_>>()).unwrap();
    }
    println!("\nM83B_DEMO_RANK={r}\nM83B_DEMO=PASS");
}

#[test]
fn emission_129_boundary() {
    for recipe in RECIPES {
        let cycle=match recipe {RecipeId::FixedV1=>256,RecipeId::ShiftedV1=>255};
        for (plain,pulse) in [(WaveBField::Triangle2,WaveBField::Modulated2),(WaveBField::Triangle7,WaveBField::Modulated7)] {
            let mut p128=BTreeSet::new(); let mut p129=BTreeSet::new(); let mut b129=BTreeSet::new();
            for seed in SEEDS {
                let mut machine=VisionMachine::new(recipe.recipe(),seed).unwrap();
                let mut a=Vec::new(); let mut b=Vec::new();
                for _ in 0..cycle*129 {
                    let record=machine.step().unwrap();
                    if matches!(record.event,MotionEvent::Emit{..}) {
                        a.push(plain.sample_landing(&record,seed).unwrap().to_bytes());
                        b.push(pulse.sample_landing(&record,seed).unwrap().to_bytes());
                        assert_eq!(record.tick,cycle as u64*a.len() as u64);
                    }
                }
                assert_eq!(a.len(),129);
                assert_eq!(&a[..128],&b[..128]);
                assert_eq!(&a[..128],Context::new(recipe,plain,seed,128).unwrap().generate().unwrap().as_slice());
                p128.insert(a[..128].to_vec()); p129.insert(a); b129.insert(b);
            }
            assert_eq!((p128.len(),p129.len(),b129.len()),(8,8,9));
            assert!(!WaveBSequenceIndex::new(recipe,pulse,128).unwrap().seed_bit_observable());
            assert!(WaveBSequenceIndex::new(recipe,pulse,129).unwrap().seed_bit_observable());
        }
    }
    println!("\nM83B_PULSE_BOUNDARY=PASS");
}

#[test]
fn production_matrix() {
    println!("\nM83B_HEADER,recipe,field,h,m,seeds,tagged_schedules,joint_distinct,shared_outputs,joint_bits,joint_bytes");
    let mut rows=0;
    for recipe in RECIPES {
        let recipe_name=match recipe {RecipeId::FixedV1=>"fixed-v1",RecipeId::ShiftedV1=>"shifted-v1"};
        for field in WaveBField::ALL {
            let full=sources(recipe,field,128);
            for h in [8,16,32,64,128] {
                let s:Vec<_>=full.iter().map(|(seed,stream)|(*seed,stream[..h].to_vec())).collect();
                let mut ms:Vec<_>=if h==8 {(0..=h).collect()} else {vec![0,1,2,h/2,h-1,h]};
                if h==128 {ms.push(16);ms.sort_unstable();}
                for m in ms {
                    let a=idx(&s,m);
                    let c=a.counts();
                    assert_eq!(c,intersection_counts(&s,m),"{recipe_name} {} {h} {m}",field.id());
                    let layout=SelectorLayout::new(c.distinct).unwrap();
                    if h==8 {
                        let old=JointIndex::new(&s,m).unwrap();
                        assert_eq!(c.distinct,old.capacity());
                        assert_eq!(c.shared,old.stats().shared_outputs);
                        for (i,e) in old.entries().iter().enumerate() {
                            assert_eq!(a.rank(&e.output),Ok(i as u128));
                            assert_eq!(a.unrank(i as u128).unwrap().witnesses,e.witnesses);
                        }
                    }
                    for r in [0,c.distinct/2,c.distinct-1] {
                        let d=a.unrank(layout.decode(&layout.encode(r).unwrap()).unwrap()).unwrap();
                        assert_eq!(a.rank(&d.output),Ok(r));
                        replay(recipe,field,h,&d.output,&d.witnesses);
                        if r+1<c.distinct {assert!(d.output<a.unrank(r+1).unwrap().output);}
                    }
                    assert_eq!(a.unrank(c.distinct),Err(Error::RankOutOfRange));
                    for (seed,stream) in &s {
                        let single=idx(&[(*seed,stream.clone())],m);
                        let old=OutputIndex::new(stream).unwrap();
                        assert_eq!(single.counts().distinct,old.capacity(m));
                        let target=&stream[..m];
                        let r=a.rank(target).unwrap();
                        let d=a.unrank(r).unwrap();
                        assert_eq!(d.output.as_slice(),target);
                        assert!(d.witnesses.contains_key(seed));
                        replay(recipe,field,h,&d.output,&d.witnesses);
                    }
                    if m>0 {let mut missing=s[0].1[..m].to_vec(); missing[0]=[0;6]; if !s.iter().any(|(_,v)|v.contains(&missing[0])) {assert_eq!(a.rank(&missing),Err(Error::Unreachable));}}
                    let w=a.work();
                    eprintln!("M83B_WORK,{recipe_name},{},{h},{m},{},{},{},{},{},{}",field.id(),w.states,w.positions,w.cache_hits,w.branches,w.peak_cached_states,w.max_depth);
                    println!("\nM83B_ROW,{recipe_name},{},{h},{m},{},{},{},{},{},{}",field.id(),s.len(),choose(h,m).unwrap()*s.len() as u128,c.distinct,c.shared,layout.bits(),layout.bytes());
                    rows+=1;
                }
            }
        }
    }
    assert_eq!(rows,272);
    println!("\nM83B_MATRIX_ROWS={rows}");
}
