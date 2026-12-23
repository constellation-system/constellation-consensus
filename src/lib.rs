// Copyright © 2024-26 The Johns Hopkins Applied Physics Laboratory LLC.
//
// This program is free software: you can redistribute it and/or
// modify it under the terms of the GNU Affero General Public License,
// version 3, as published by the Free Software Foundation.  If you
// would like to purchase a commercial license for this software, please
// contact APL’s Tech Transfer at 240-592-0817 or
// techtransfer@jhuapl.edu.
//
// This program is distributed in the hope that it will be useful, but
// WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
// Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public
// License along with this program.  If not, see
// <https://www.gnu.org/licenses/>.

//! Consensus component for the Constellation distributed systems platform.
//!
//! This crate provides an embeddable consensus component that type
//! that can be instantiated within a larger application.
//!
//! # The Consensus Component
//!
//! The top-level type implementing the consensus component is
//! [`ConsensusComponent`](crate::component::ConsensusComponent).  See
//! its documentation for details on its functionality.
//!
//! ## Standalone Implementation
//!
//! The [`ConsensusComponent`](crate::component::ConsensusComponent)
//! type is intended for embedding into a larger application; if the
//! `standalone` feature is enabled, then a standalone binary named
//! `constellation_consensus`, which wraps this type using the
//! [`constellation_standalone`] crate will also be created.

#![allow(clippy::redundant_field_names)]
#![allow(clippy::type_complexity)]

pub mod component;
pub mod config;
pub mod types;

mod peers;
mod recv;
mod state;
