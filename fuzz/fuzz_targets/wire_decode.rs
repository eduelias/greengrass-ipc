#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    greengrass_ipc::__fuzz::fuzz_wire_bytes(data);
});
