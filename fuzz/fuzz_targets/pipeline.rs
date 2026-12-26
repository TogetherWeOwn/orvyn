#![no_main]
use libfuzzer_sys::fuzz_target;

#[global_allocator]
static ALLOC: nzb_fuzz_harness::CountingAlloc = nzb_fuzz_harness::CountingAlloc;

fuzz_target!(|data: &[u8]| {
    nzb_fuzz_harness::fuzz_pipeline(data);
});
