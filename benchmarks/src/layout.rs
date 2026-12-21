const fn layout(code:u16)->Option<(usize,&'static [usize])>{
    let [len,kind]=code.to_be_bytes();
    Some(match (kind,len) {
        (b'A',36)=>(4,&[8,1,4,8,4]),
        (b'D',19)=>(9,&[8]),
        (b'X',23)=>(10,&[8,4]),
        (b'U',35)=>(12,&[8,8,4,4]),
        (b'L',26)=>(16,&[4,8,1,1,1]),
        (b'E',31)=>(21,&[8,4,8]),
        (b'F',40)=>(24,&[8,1,4,8,4,4]),
        (b'R',39)=>(30,&[8,1,1,4,1,8,5]),
        (b'H',25)=>(37,&[8,1,1,4]),
        (b'Y',20)=>(41,&[8,1]),
        (b'S',12)=>(43,&[1]),
        (b'P',44)=>(44,&[8,1,4,8,4,8]),
        (b'C',36)=>(50,&[8,4,8,1,4]),
        (b'I',50)=>(55,&[8,8,1,8,4,4,4,1,1]),
        (b'K',28)=>(64,&[8,4,1,4]),
        (b'V',35)=>(68,&[8,8,8]),
        (b'Q',40)=>(71,&[8,8,4,8,1]),
        (b'B',19)=>(76,&[8]),
        (b'W',12)=>(77,&[1]),
        (b'N',20)=>(78,&[8,1]),
        (b'J',35)=>(80,&[8,4,4,8]),
        (b'h',21)=>(84,&[8,1,1]),
        _=>return None
    })
}
fn literal(s:&[u8])->Option<u64>{
    let s=s.strip_suffix(b"\r").unwrap_or(s);
    if s.is_empty() || s.len()>36{return None}
    let end=s.iter().position(|c|matches!(*c,b'e'|b'E')).unwrap_or(s.len());
    let mut power=8i32;
    if end<s.len(){
        let e=std::str::from_utf8(&s[end+1..]).ok()?.parse::<i16>().ok()?;
        power+=e as i32;
    }
    let mut n=0u128;
    let mut dot=false;
    let mut digits=0;
    for &c in &s[..end]{
        if c==b'.' && !dot{dot=true;continue}
        if !c.is_ascii_digit(){return None}
        n=n*10+(c-b'0') as u128;
        digits+=1;
        if dot{power-=1;}
    }
    if digits==0{return None}
    if n==0{return Some(0)}
    let scale=10u128.checked_pow(power.unsigned_abs())?;
    let result=if power>=0{n.checked_mul(scale)?}else{
        if n%scale!=0{return None}
        n/scale
    };
    result.try_into().ok()
}
