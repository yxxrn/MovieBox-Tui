pub mod client;
pub mod parser;

pub use client::{HdHub4uClient, HdHub4uError};

use super::models::ProviderKind;

crate::providers::delegate_provider!(
    HdHub4uClient,
    ProviderKind::HdHub4u,
    search: search(query, page) with [query, page],
    details: with [id],
    streams: releases(id, season, episode) with [id, season, episode]
);
