pub mod client;
pub mod parser;

pub use client::{MoviesDriveClient, MoviesDriveError};

use super::models::ProviderKind;

crate::providers::delegate_provider!(
    MoviesDriveClient,
    ProviderKind::MoviesDrive,
    search: search(query, page) with [query, page],
    details: with [id],
    streams: releases(id, season, episode) with [id, season, episode]
);
