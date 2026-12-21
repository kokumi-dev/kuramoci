//! End-to-end tests. Each test starts `kuramoci` as a separate process and
//! uses it over HTTP, as a client would.

mod api;
mod blobs;
mod cli;
mod damaged;
mod deletes;
mod garbage;
mod manifests;
// Reads the memory and socket queues of `kuramoci` from /proc.
#[cfg(target_os = "linux")]
mod memory;
mod mounts;
mod referrers;
mod reserve;
mod server;
mod storage;
mod support;
mod tags;
mod uploads;
