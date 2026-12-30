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

//! Configuration objects.
//!
//! This module provides configuration objects for creating various
//! types in this crate.  Configuration objects support
//! serialization/deserialization through [`serde`], and are designed
//! specifically to be serialized and deserialized as YAML using
//! `yaml_serde`.

use constellation_channels::config::ThreadedNSNameCachesConfig;
use constellation_component_common::config::DispatchLargeObjBusConfig;
use constellation_component_common::config::MulticastDatagramBusConfig;
use serde::Deserialize;
use serde::Serialize;

/// Configuration object for the consensus component.
///
/// # YAML Format
///
/// The YAML format has the following fields:
///
/// - `round-ids`: Configuration for round ID generators.  This field is
///   optional.
///
/// - `hash`: Configuration for the hash algorithm for forming batches.  This
///   field is optional.
///
/// - `proto`: Configuration for the consensus protocol.  This field is
///   optional.
///
/// - `multicast`: [`MulticastDatagramBusConfig`] for the bus used for the
///   consensus protocol.
///
/// - `peers`: [`DispatchLargeObjBusConfig`] for the bus used for peer
///   communications.
///
/// - `peers-size-hint`: Size hint for expected maximum number of peer sessions.
///
/// - `peers-pending-size-hint`: Size hint for expected maximum number of
///   pending peer messages.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename = "consensus-component")]
#[serde(rename_all = "kebab-case")]
pub struct ConsensusComponentConfig<
    RoundIDs,
    Proto,
    PartyID,
    Hash,
    ConsensusAuthN,
    ConsensusUnix,
    ConsensusUDP,
    ConsensusEnc,
    ConsensusDec,
    ConsensusResolver,
    ConsensusEpochs,
    ConsensusMsgAuthN,
    PeerHash,
    PeerSessAuth,
    PeerMsgAuth,
    PeerProtoAuth,
    PeerUnix,
    PeerUDP,
    PeerIDs,
    PeerEpochs
> where
    RoundIDs: Default,
    Proto: Default,
    Hash: Default,
    ConsensusResolver: Default,
    ConsensusEpochs: Default,
    ConsensusUnix: Default,
    ConsensusUDP: Default,
    ConsensusEnc: Default,
    ConsensusDec: Default,
    PeerHash: Default,
    PeerUnix: Default,
    PeerUDP: Default,
    PeerIDs: Default,
    PeerEpochs: Default {
    /// Channel registry configuration.
    #[serde(default)]
    round_ids: RoundIDs,
    #[serde(default)]
    hash: Hash,
    #[serde(default)]
    proto: Proto,
    #[serde(flatten)]
    multicast: MulticastDatagramBusConfig<
        PartyID,
        ConsensusAuthN,
        ConsensusUnix,
        ConsensusUDP,
        ConsensusEnc,
        ConsensusDec,
        ConsensusResolver,
        ConsensusEpochs,
        ConsensusMsgAuthN
    >,
    peers: DispatchLargeObjBusConfig<
        PeerHash,
        PeerSessAuth,
        PeerMsgAuth,
        PeerProtoAuth,
        PeerUnix,
        PeerUDP,
        (),
        (),
        PeerIDs,
        PeerEpochs
    >,
    #[serde(default)]
    peers_size_hint: Option<usize>,
    #[serde(default)]
    peers_pending_size_hint: Option<usize>
}

impl<
    RoundIDs,
    Proto,
    PartyID,
    Hash,
    ConsensusAuthN,
    ConsensusUnix,
    ConsensusUDP,
    ConsensusEnc,
    ConsensusDec,
    ConsensusResolver,
    ConsensusEpochs,
    ConsensusMsgAuthN,
    PeerHash,
    PeerSessAuth,
    PeerMsgAuth,
    PeerProtoAuth,
    PeerUnix,
    PeerUDP,
    PeerIDs,
    PeerEpochs
>
    ConsensusComponentConfig<
        RoundIDs,
        Proto,
        PartyID,
        Hash,
        ConsensusAuthN,
        ConsensusUnix,
        ConsensusUDP,
        ConsensusEnc,
        ConsensusDec,
        ConsensusResolver,
        ConsensusEpochs,
        ConsensusMsgAuthN,
        PeerHash,
        PeerSessAuth,
        PeerMsgAuth,
        PeerProtoAuth,
        PeerUnix,
        PeerUDP,
        PeerIDs,
        PeerEpochs
    >
where
    RoundIDs: Default,
    Proto: Default,
    Hash: Default,
    ConsensusResolver: Default,
    ConsensusEpochs: Default,
    ConsensusUnix: Default,
    ConsensusUDP: Default,
    ConsensusEnc: Default,
    ConsensusDec: Default,
    PeerHash: Default,
    PeerUnix: Default,
    PeerUDP: Default,
    PeerIDs: Default,
    PeerEpochs: Default
{
    /// Get the multicast bus configuration used for the consensus protocol.
    #[inline]
    pub fn multicast(
        &self
    ) -> &MulticastDatagramBusConfig<
        PartyID,
        ConsensusAuthN,
        ConsensusUnix,
        ConsensusUDP,
        ConsensusEnc,
        ConsensusDec,
        ConsensusResolver,
        ConsensusEpochs,
        ConsensusMsgAuthN
    > {
        &self.multicast
    }

    /// Get the round ID generator configuration.
    #[inline]
    pub fn round_ids(&self) -> &RoundIDs {
        &self.round_ids
    }

    /// Get the consensus protocol configuration.
    #[inline]
    pub fn proto(&self) -> &Proto {
        &self.proto
    }

    /// Get the hash algorithm configuration.
    #[inline]
    pub fn hash(&self) -> &Hash {
        &self.hash
    }

    /// Get the dispatch bus configuration used in the peer communications.
    #[inline]
    pub fn peers(
        &self
    ) -> &DispatchLargeObjBusConfig<
        PeerHash,
        PeerSessAuth,
        PeerMsgAuth,
        PeerProtoAuth,
        PeerUnix,
        PeerUDP,
        (),
        (),
        PeerIDs,
        PeerEpochs
    > {
        &self.peers
    }

    /// Decompose this `ConsensusComponentConfig` into its components.
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. The round ID generator configuration.
    ///
    /// 1. The hash algorithm configuration.
    ///
    /// 1. The consensus protocol configuration.
    ///
    /// 1. The multicast bus configuration used in the consensus protocol.
    ///
    /// 1. The dispatch bus configuration used in the peer communications.
    ///
    /// 1. Size hint for the expected maximum number of peers.
    ///
    /// 1. Size hint for the expected maximum number of pending peer messages.
    #[inline]
    pub fn take(
        self
    ) -> (
        RoundIDs,
        Hash,
        Proto,
        MulticastDatagramBusConfig<
            PartyID,
            ConsensusAuthN,
            ConsensusUnix,
            ConsensusUDP,
            ConsensusEnc,
            ConsensusDec,
            ConsensusResolver,
            ConsensusEpochs,
            ConsensusMsgAuthN
        >,
        DispatchLargeObjBusConfig<
            PeerHash,
            PeerSessAuth,
            PeerMsgAuth,
            PeerProtoAuth,
            PeerUnix,
            PeerUDP,
            (),
            (),
            PeerIDs,
            PeerEpochs
        >,
        Option<usize>,
        Option<usize>
    ) {
        (
            self.round_ids,
            self.hash,
            self.proto,
            self.multicast,
            self.peers,
            self.peers_size_hint,
            self.peers_pending_size_hint
        )
    }
}

/// Top-level configuration object for a standalone consensus component.
///
/// # YAML Format
///
/// The YAML format has the following fields:
///
/// - `name-caches`: A [`ThreadedNSNameCachesConfig`] for the name caches.
///
/// - `consensus`: A [`ConsensusComponentConfig`].
#[cfg(feature = "standalone")]
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename = "consensus-config")]
#[serde(rename_all = "kebab-case")]
pub struct StandaloneConfig<
    RoundIDs,
    Proto,
    Hash,
    ConsensusAuthN,
    ConsensusUnix,
    ConsensusUDP,
    ConsensusEnc,
    ConsensusDec,
    ConsensusResolver,
    ConsensusEpochs,
    ConsensusMsgAuthN,
    PeerHash,
    PeerSessAuth,
    PeerMsgAuth,
    PeerProtoAuth,
    PeerUnix,
    PeerUDP,
    PeerIDs,
    PeerEpochs
> where
    RoundIDs: Default,
    Proto: Default,
    Hash: Default,
    ConsensusResolver: Default,
    ConsensusEpochs: Default,
    ConsensusUnix: Default,
    ConsensusUDP: Default,
    ConsensusEnc: Default,
    ConsensusDec: Default,
    PeerHash: Default,
    PeerUnix: Default,
    PeerUDP: Default,
    PeerIDs: Default,
    PeerEpochs: Default {
    /// Name cache configuration.
    #[serde(default)]
    name_caches: ThreadedNSNameCachesConfig,
    /// Core consensus engine configuration.
    consensus: ConsensusComponentConfig<
        RoundIDs,
        Proto,
        String,
        Hash,
        ConsensusAuthN,
        ConsensusUnix,
        ConsensusUDP,
        ConsensusEnc,
        ConsensusDec,
        ConsensusResolver,
        ConsensusEpochs,
        ConsensusMsgAuthN,
        PeerHash,
        PeerSessAuth,
        PeerMsgAuth,
        PeerProtoAuth,
        PeerUnix,
        PeerUDP,
        PeerIDs,
        PeerEpochs
    >
}

#[cfg(feature = "standalone")]
impl<
    RoundIDs,
    Proto,
    Hash,
    ConsensusAuthN,
    ConsensusUnix,
    ConsensusUDP,
    ConsensusEnc,
    ConsensusDec,
    ConsensusResolver,
    ConsensusEpochs,
    ConsensusMsgAuthN,
    PeerHash,
    PeerSessAuth,
    PeerMsgAuth,
    PeerProtoAuth,
    PeerUnix,
    PeerUDP,
    PeerIDs,
    PeerEpochs
>
    StandaloneConfig<
        RoundIDs,
        Proto,
        Hash,
        ConsensusAuthN,
        ConsensusUnix,
        ConsensusUDP,
        ConsensusEnc,
        ConsensusDec,
        ConsensusResolver,
        ConsensusEpochs,
        ConsensusMsgAuthN,
        PeerHash,
        PeerSessAuth,
        PeerMsgAuth,
        PeerProtoAuth,
        PeerUnix,
        PeerUDP,
        PeerIDs,
        PeerEpochs
    >
where
    RoundIDs: Default,
    Proto: Default,
    Hash: Default,
    ConsensusResolver: Default,
    ConsensusEpochs: Default,
    ConsensusUnix: Default,
    ConsensusUDP: Default,
    ConsensusEnc: Default,
    ConsensusDec: Default,
    PeerHash: Default,
    PeerUnix: Default,
    PeerUDP: Default,
    PeerIDs: Default,
    PeerEpochs: Default
{
    /// Get the consensus component configuration.
    #[inline]
    pub fn consensus(
        &self
    ) -> &ConsensusComponentConfig<
        RoundIDs,
        Proto,
        String,
        Hash,
        ConsensusAuthN,
        ConsensusUnix,
        ConsensusUDP,
        ConsensusEnc,
        ConsensusDec,
        ConsensusResolver,
        ConsensusEpochs,
        ConsensusMsgAuthN,
        PeerHash,
        PeerSessAuth,
        PeerMsgAuth,
        PeerProtoAuth,
        PeerUnix,
        PeerUDP,
        PeerIDs,
        PeerEpochs
    > {
        &self.consensus
    }

    /// Decompose this `StandaloneConfig` into its components.
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. The name cache configuration.
    ///
    /// 1. The consensus component configuration.
    #[inline]
    pub fn take(
        self
    ) -> (
        ThreadedNSNameCachesConfig,
        ConsensusComponentConfig<
            RoundIDs,
            Proto,
            String,
            Hash,
            ConsensusAuthN,
            ConsensusUnix,
            ConsensusUDP,
            ConsensusEnc,
            ConsensusDec,
            ConsensusResolver,
            ConsensusEpochs,
            ConsensusMsgAuthN,
            PeerHash,
            PeerSessAuth,
            PeerMsgAuth,
            PeerProtoAuth,
            PeerUnix,
            PeerUDP,
            PeerIDs,
            PeerEpochs
        >
    ) {
        (self.name_caches, self.consensus)
    }
}

// #[test]
// fn test_party_config() {
// let yaml = concat!(
// "retry:\n",
// "  factor: 100\n",
// "  exp-base: 2.0\n",
// "  exp-factor: 1.0\n",
// "  exp-rounds-cap: 20\n",
// "  linear-factor: 1.0\n",
// "  linear-rounds-cap: 50\n",
// "  max-random: 100\n",
// "  addend: 50\n",
// "udp:\n",
// "  addr: 10.10.10.10\n",
// "  port: 10000\n"
// );
// let retry = Retry::new(100, 2.0, 1.0, 20, 1.0, Some(50), 100, 50);
// let addr: SocketAddr = "10.10.10.10:10000".parse().unwrap();
// let udp = UDPFarChannelConfig::new(addr.ip(), addr.port());
// let endpoint = CompoundFarChannelConfig::UDP { udp: udp };
// let expected = PartyConfig {
// retry: retry,
// endpoint: endpoint
// };
// let actual = serde_yaml::from_str(yaml).unwrap();
//
// assert_eq!(expected, actual);
// }
//
// #[test]
// fn test_static_parties_config() {
// let yaml = concat!(
// "parties:\n",
// "  - udp:\n",
// "      addr: 10.10.10.10\n",
// "      port: 10000\n",
// "    retry:\n",
// "      factor: 100\n",
// "      exp-base: 2.0\n",
// "      exp-factor: 1.0\n",
// "      exp-rounds-cap: 20\n",
// "      linear-factor: 1.0\n",
// "      linear-rounds-cap: 50\n",
// "      max-random: 100\n",
// "      addend: 50\n",
// "  - unix:\n",
// "      path: /var/run/test/test.sock"
// );
// let retry = Retry::new(100, 2.0, 1.0, 20, 1.0, Some(50), 100, 50);
// let addr: SocketAddr = "10.10.10.10:10000".parse().unwrap();
// let udp = UDPFarChannelConfig::new(addr.ip(), addr.port());
// let endpoint = CompoundFarChannelConfig::UDP { udp: udp };
// let party_1 = PartyConfig {
// retry: retry,
// endpoint: endpoint
// };
// let path = PathBuf::from("/var/run/test/test.sock");
// let unix = UnixFarChannelConfig::new(path);
// let endpoint = CompoundFarChannelConfig::Unix { unix: unix };
// let party_2 = PartyConfig {
// retry: Retry::default(),
// endpoint: endpoint
// };
// let expected = StaticPartiesConfig {
// parties: vec![party_1, party_2]
// };
// let actual = serde_yaml::from_str(yaml).unwrap();
//
// assert_eq!(expected, actual);
// }
// #[test]
// fn test_parties_static_parties_config() {
// let yaml = concat!(
// "static:\n",
// "  parties:\n",
// "    - udp:\n",
// "        addr: 10.10.10.10\n",
// "        port: 10000\n",
// "      retry:\n",
// "        factor: 100\n",
// "        exp-base: 2.0\n",
// "        exp-factor: 1.0\n",
// "        exp-rounds-cap: 20\n",
// "        linear-factor: 1.0\n",
// "        linear-rounds-cap: 50\n",
// "        max-random: 100\n",
// "        addend: 50\n",
// "    - unix:\n",
// "        path: /var/run/test/test.sock"
// );
// let retry = Retry::new(100, 2.0, 1.0, 20, 1.0, Some(50), 100, 50);
// let addr: SocketAddr = "10.10.10.10:10000".parse().unwrap();
// let udp = UDPFarChannelConfig::new(addr.ip(), addr.port());
// let endpoint = CompoundFarChannelConfig::UDP { udp: udp };
// let party_1 = PartyConfig {
// retry: retry,
// endpoint: endpoint
// };
// let path = PathBuf::from("/var/run/test/test.sock");
// let unix = UnixFarChannelConfig::new(path);
// let endpoint = CompoundFarChannelConfig::Unix { unix: unix };
// let party_2 = PartyConfig {
// retry: Retry::default(),
// endpoint: endpoint
// };
// let parties = StaticPartiesConfig {
// parties: vec![party_1, party_2]
// };
// let expected = PartiesConfig::Static { parties: parties };
// let actual = serde_yaml::from_str(yaml).unwrap();
//
// assert_eq!(expected, actual);
// }
