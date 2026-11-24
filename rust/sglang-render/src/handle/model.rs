use std::time::Instant;

use sglang_processor::openai::Responder;

pub(crate) struct Pending {
    pub(crate) responder: Responder,
    pub(crate) stream: bool,
}

pub(super) struct Entry {
    pub(super) pending: Pending,
    pub(super) expires: Instant,
}
