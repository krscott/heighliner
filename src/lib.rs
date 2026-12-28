//! Heighliner is a control plane for a Tailscale fleet: it keeps
//! directories replicated with Syncthing, moves Bluetooth Peripherals
//! between Nodes, and takes Remote Input from the web UI.

pub mod api;
pub mod app;
mod atomic;
pub mod auth;
pub mod backup;
pub mod bluetooth;
pub mod cli;
pub mod cloud;
pub mod config;
pub mod config_file;
pub mod couchdb;
pub mod daemon;
pub mod database;
pub mod discovery;
pub mod hlc;
mod http;
pub mod input;
pub mod model;
pub mod protocol;
pub mod record;
pub mod syncthing;
pub mod tailscale;
pub mod tv;
