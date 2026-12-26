fn main() -> Result<(), Box<dyn std::error::Error>> {
    let events = "../match-events/proto";
    println!("cargo:rerun-if-changed=proto");
    println!("cargo:rerun-if-changed={events}");
    let files = [
        "proto/raft_transport.proto",
        "proto/market_data.proto",
        "proto/order_entry.proto",
    ];
    let descriptors = protox::compile(files, ["proto", events])?;
    tonic_prost_build::configure()
        .bytes(".")
        .extern_path(".exchange.events.v1", "::match_events::proto")
        .compile_fds(descriptors)?;
    Ok(())
}
