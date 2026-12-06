//! Domain core: models, the messaging port, persistence ports, org directory port and
//! the audit service. Nothing here depends on a concrete channel, an LLM vendor, or a
//! concrete tool backend.

pub mod audit;
pub mod db;
pub mod messaging;
pub mod org;
pub mod schemas;
