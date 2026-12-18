//! End-to-end tests. Each test starts `kuramoci` as a separate process and
//! uses it over HTTP, as a client would.

mod api;
mod cli;
mod server;
mod support;
