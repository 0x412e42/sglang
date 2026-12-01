//! What a render depends on, to tell a sidecar and a worker that would tokenize
//! or answer differently apart. Only logged at startup until `LowerResponse`
//! carries it again (#52594).
//!
//! `sglang-render-v1:` then the hex SHA-256 of, in order:
//! - the tokenizer file, then each of [`TOKENIZER_FILES`] (from the tokenizer
//!   path) and [`MODEL_FILES`] (from the model path): its label and a NUL, then
//!   `1`, its length as u64 little-endian and its bytes, or `0` when the model
//!   has no such file;
//! - `--chat-template` the same way, its file's bytes, or its name when it is
//!   a built-in template;
//! - the JSON of [`ModelArgs`]'s rendering settings.
//!
//! Paths and the revision are left out: the same files elsewhere match.

use std::fs;

use sglang_processor::{resolve_model_file, resolve_tokenizer_file};
use sha2::{Digest, Sha256};

use crate::model::args::ModelArgs;

const VERSION: &str = "sglang-render-v1";

const TOKENIZER_FILES: [&str; 4] = [
    "tokenizer_config.json",
    "special_tokens_map.json",
    "chat_template.jinja",
    "chat_template.json",
];

const MODEL_FILES: [&str; 2] = ["config.json", "generation_config.json"];

pub(crate) fn compute(args: &ModelArgs) -> Result<String, String> {
    let revision = args.revision.as_deref();
    let tokenizer_file = resolve_tokenizer_file(args.tokenizer_path(), revision)
        .ok_or("no tokenizer file to fingerprint")?;
    let mut hash = Sha256::new();
    add(&mut hash, "tokenizer", Some(read(&tokenizer_file)?));
    let files = TOKENIZER_FILES
        .iter()
        .map(|name| (args.tokenizer_path(), *name))
        .chain(
            MODEL_FILES
                .iter()
                .map(|name| (args.model_path.as_str(), *name)),
        );
    for (path, name) in files {
        let contents = resolve_model_file(path, revision, name)
            .map(|file| read(&file))
            .transpose()?;
        add(&mut hash, name, contents);
    }
    let chat_template = args
        .chat_template
        .as_deref()
        .map(|template| fs::read(template).unwrap_or_else(|_| template.as_bytes().to_vec()));
    add(&mut hash, "chat_template", chat_template);
    let settings = serde_json::to_vec(args).map_err(|error| error.to_string())?;
    hash.update(settings);
    let digest: String = hash
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(format!("{VERSION}:{digest}"))
}

fn read(file: &str) -> Result<Vec<u8>, String> {
    fs::read(file).map_err(|error| format!("read {file}: {error}"))
}

fn add(hash: &mut Sha256, label: &str, contents: Option<Vec<u8>>) {
    hash.update(label.as_bytes());
    hash.update([0]);
    match contents {
        Some(bytes) => {
            hash.update([1]);
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
        None => hash.update([0]),
    }
}
