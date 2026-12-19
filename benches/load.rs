//! Linux load tests. See docs/performance.md for setup and interpretation.
#[cfg(target_os = "linux")]
#[path = "load/linux.rs"]
mod linux;

fn main() {
    #[cfg(target_os = "linux")]
    linux::run();
}
