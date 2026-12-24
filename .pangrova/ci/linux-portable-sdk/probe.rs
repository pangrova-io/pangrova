#![no_std]

#[unsafe(no_mangle)]
pub extern "C" fn pangrova_rust_probe(value: i32) -> i32 {
    value.wrapping_mul(3).wrapping_add(1)
}

#[panic_handler]
fn panic(_: &core::panic::PanicInfo<'_>) -> ! {
    loop { core::hint::spin_loop() }
}
