//! REQ-056 skills market and remote skill import.

pub mod archive;
pub mod cache;
pub mod fetcher;
pub mod install;
pub mod sources;

#[cfg(test)]
mod tests;

pub use fetcher::{FetcherConfig, ImportUrlPlan, plan_import_url};
pub use install::{MarketConfig, SkillMarketService};
pub use sources::{SOURCES, SourceDef, SourceLayout};
