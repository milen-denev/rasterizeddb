// What the CPU *and the OS* really support. Build: rustc -O cpu.rs
#[cfg(target_arch = "x86_64")]
fn xgetbv0() -> u64 {
    let (lo, hi): (u32, u32);
    unsafe {
        std::arch::asm!("xgetbv", in("ecx") 0u32, out("eax") lo, out("edx") hi,
            options(nomem, nostack, preserves_flags));
    }
    ((hi as u64) << 32) | lo as u64
}

#[cfg(target_arch = "x86_64")]
fn main() {
    use std::arch::x86_64::{__cpuid, __cpuid_count};
    let l1 = __cpuid(1);
    let l7 = __cpuid_count(7, 0);
    let osxsave = l1.ecx & (1 << 27) != 0;
    let xcr0 = if osxsave { xgetbv0() } else { 0 };
    let os_ymm = xcr0 & 0b110 == 0b110;          // XMM + YMM state saved
    let os_zmm = xcr0 & 0b1110_0110 == 0b1110_0110; // + opmask, ZMM0-15 upper, ZMM16-31
    let avx2 = os_ymm && l7.ebx & (1 << 5) != 0;
    let bmi2 = l7.ebx & (1 << 8) != 0;
    let avx512 = os_zmm
        && l7.ebx & (1 << 16) != 0   // F
        && l7.ebx & (1 << 17) != 0   // DQ
        && l7.ebx & (1 << 30) != 0   // BW
        && l7.ebx & (1 << 31) != 0;  // VL
    let vbmi = os_zmm && l7.ecx & (1 << 1) != 0;
    // Family, to tell where PEXT/PDEP are microcoded (AMD before Zen 3).
    let v = __cpuid(0);
    let mut vendor = [0u8; 12];
    vendor[0..4].copy_from_slice(&v.ebx.to_le_bytes());
    vendor[4..8].copy_from_slice(&v.edx.to_le_bytes());
    vendor[8..12].copy_from_slice(&v.ecx.to_le_bytes());
    let vendor = String::from_utf8_lossy(&vendor).to_string();
    let family = ((l1.eax >> 8) & 0xf) + ((l1.eax >> 20) & 0xff);
    let fast_pext = bmi2 && (vendor == "GenuineIntel" || (vendor == "AuthenticAMD" && family >= 0x19));
    println!("vendor {vendor} family {family:#x}");
    println!("avx2 {avx2}  bmi2 {bmi2}  fast_pext {fast_pext}");
    println!("avx512 (F+BW+VL+DQ, OS-enabled) {avx512}  vbmi {vbmi}");
    println!("std says avx2: {}", is_x86_feature_detected!("avx2"));
}
#[cfg(not(target_arch = "x86_64"))]
fn main() { println!("not x86-64: portable paths only"); }
