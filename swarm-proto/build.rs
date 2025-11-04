fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile(
            &[
                "proto/common.proto",
                "proto/work_coordinator.proto",
            ],
            &["proto"],  // Include directory for imports
        )?;
    Ok(())
}