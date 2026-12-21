//! Generate the LAN protocol with a build-host compiler, never a runtime dependency.
use std::error::Error;

type BuildError = Box<dyn Error>;

fn main() -> Result<(), BuildError> {
    let mut config = tonic_prost_build::Config::new();
    let _ = config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    tonic_prost_build::configure().compile_with_config(
        config,
        &["../../proto/cluster.proto"],
        &["../../proto"],
    )?;
    Ok(())
}
