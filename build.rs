use std::{
    env, fs,
    path::{Path, PathBuf},
};

fn collect(path: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            collect(&path, files);
        } else if path.extension().is_some_and(|ext| ext == "proto") {
            files.push(path);
        }
    }
}

fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    for version in ["v1", "v2", "v3"] {
        let root = PathBuf::from("proto").join(version);
        let dest = out.join(version);
        fs::create_dir_all(&dest).unwrap();
        let mut files = Vec::new();
        collect(&root, &mut files);
        files.sort();
        let mut config = prost_build::Config::new();
        config.protoc_executable(protoc_bin_vendored::protoc_bin_path().unwrap());
        config
            .out_dir(&dest)
            .include_file("mod.rs")
            .file_descriptor_set_path(out.join(format!("{version}.bin")));
        config.compile_protos(&files, &[root]).unwrap();
        // prost normalizes distinct protobuf identifiers to the same Rust name.
        // Retain both original descriptors and give the second Rust enum a
        // distinct name. Its numbers match, but its variant names differ.
        if version == "v3" {
            let file = dest.join("webcast.model.data.rs");
            let text = fs::read_to_string(&file).unwrap();
            let marker = "pub enum SubPinCardTextTextType {";
            if let Some(first) = text.find(marker)
                && let Some(second_offset) = text[first + marker.len()..].find(marker)
            {
                let second = first + marker.len() + second_offset;
                let start = text[..second].rfind("#[derive(").unwrap();
                let following = text[second + marker.len()..]
                    .find("#[derive(")
                    .map(|i| second + marker.len() + i)
                    .unwrap_or(text.len());
                let renamed = text[start..following]
                    .replace("SubPinCardTextTextType", "SubPinCardLegacyTextType");
                fs::write(
                    file,
                    format!("{}{}{}", &text[..start], renamed, &text[following..]),
                )
                .unwrap();
                let api_file = dest.join("webcast.chatroom.rs");
                // prost groups chatroom.api.proto into its declared package.
                let api_file = if api_file.exists() {
                    api_file
                } else {
                    dest.join("webcast.chatroom.api.rs")
                };
                if api_file.exists() {
                    let api = fs::read_to_string(&api_file).unwrap();
                    if let Some(text_start) = api.find("pub struct Text {") {
                        let text_end = api[text_start..].find("\n}").unwrap() + text_start + 2;
                        let block = api[text_start..text_end]
                            .replace("SubPinCardTextTextType", "SubPinCardLegacyTextType");
                        fs::write(
                            api_file,
                            format!("{}{}{}", &api[..text_start], block, &api[text_end..]),
                        )
                        .unwrap();
                    }
                }
            }
        }
    }
    println!("cargo:rerun-if-changed=proto");
}
