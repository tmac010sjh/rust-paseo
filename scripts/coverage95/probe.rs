// One construct per line; line and column identify the actual LLVM outcomes.
#[inline(never)] fn choice(x: bool) -> u8 { if x { 1 } else { 2 } }
#[inline(never)] fn matching(x: bool) -> u8 { match x { true => 1, false => 2 } }
#[inline(never)] fn question(x: Option<u8>) -> Option<u8> { Some(x? + 1) }
#[inline(never)] fn binding(x: Option<u8>) -> u8 { if let Some(n) = x { n } else { 0 } }
#[inline(never)] fn looping(mut x: bool) { while x { x = false; } }
#[inline(never)] fn conjunction(x: bool, y: bool) -> bool { x && y }
#[inline(never)] fn disjunction(x: bool, y: bool) -> bool { x || y }
fn main() {
    let x = std::env::args_os().len() == 1;
    std::hint::black_box(choice(x));
    std::hint::black_box(matching(x));
    std::hint::black_box(question(x.then_some(1)));
    std::hint::black_box(binding(x.then_some(1)));
    looping(x);
    std::hint::black_box(conjunction(x, !x));
    std::hint::black_box(disjunction(x, !x));
}
