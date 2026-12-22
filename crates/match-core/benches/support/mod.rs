#[cfg(not(target_os = "macos"))]
pub use tikv_jemallocator::Jemalloc as Allocator;
#[cfg(not(target_os = "macos"))]
pub const NAME: &str = "jemalloc";

#[cfg(target_os = "macos")]
pub use mimalloc::MiMalloc as Allocator;
#[cfg(target_os = "macos")]
pub const NAME: &str = "mimalloc";
