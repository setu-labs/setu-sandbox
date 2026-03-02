use std::process::Command;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // --- gRPC / Protobuf ---
    let proto_path = "../../proto/sandbox_control.proto";
    if std::path::Path::new(proto_path).exists() {
        tonic_build::compile_protos(proto_path)?;
    } else {
        eprintln!("Warning: {proto_path} not found, skipping protobuf codegen");
    }

    // --- FlatBuffers (conditional — flatc may not be installed) ---
    let fbs_path = "../../proto/sandbox_data.fbs";
    if std::path::Path::new(fbs_path).exists() {
        let flatc_available = Command::new("flatc").arg("--version").output().is_ok();

        if flatc_available {
            let out_dir = "src/generated";
            std::fs::create_dir_all(out_dir)?;

            let status = Command::new("flatc")
                .args(["--rust", "-o", out_dir, fbs_path])
                .status()?;

            if !status.success() {
                eprintln!("Warning: flatc failed, FlatBuffers types will not be generated");
            }
        } else {
            eprintln!(
                "Note: flatc not found, skipping FlatBuffers codegen. \
                 Install flatc to generate data plane types."
            );
        }
    }

    Ok(())
}
