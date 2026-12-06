//! Domain core: models, persistence ports, org directory port, audit service.
//! Nothing here depends on a channel, an LLM vendor, or a concrete tool backend.

pub mod audit;
pub mod db;
pub mod org;
pub mod schemas;
