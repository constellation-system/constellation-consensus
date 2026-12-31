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

//! Type traits for the consensus component.
//!
//! This module defines type traits for managing the large number of
//! type parameters and the complex relationships among them that
//! would otherwise be required for buses.

use std::fmt::Debug;
use std::fmt::Display;
use std::hash::Hash;

use constellation_auth::authn::AuthNed;
use constellation_auth::authn::AuthNedDestruct;
use constellation_channels::channels::UnsafeModeCtx;
use constellation_channels::resolve::cache::NSNameCachesCtx;
use constellation_common::codec::Decoder;
use constellation_common::codec::Encoder;
use constellation_common::config::Create;
use constellation_common::config::CreateWithParam;
use constellation_common::error::ScopedError;
use constellation_common::hashid::HashAlgo;
use constellation_common::hashid::HashID;
use constellation_common::net::SharedMsgs;
use constellation_component_common::bus::types::DispatchLargeObjBusTypes;
use constellation_component_common::bus::types::MulticastDatagramBusTypes;
use constellation_component_common::consensus_ctl::ConsensusCtl;
use constellation_consensus_common::oper::OperBatch;
use constellation_consensus_common::parties::PartyTypes;
use constellation_consensus_common::parties::RoundIDGenTypes;
use constellation_consensus_common::parties::RoundPartyIDTypes;
use constellation_consensus_common::parties::RoundPartyIdxTypes;
use constellation_consensus_common::proto::ConsensusProto;
use constellation_consensus_common::proto::ConsensusProtoMsgTypes;
use constellation_consensus_common::proto::ConsensusProtoOutboundTypes;
use constellation_consensus_common::round::RoundMsg;
use constellation_consensus_common::round::Rounds;
use constellation_consensus_common::round::RoundsAdvance;
use constellation_consensus_common::round::RoundsRecv;
use constellation_consensus_common::round::RoundsSetParties;
use constellation_consensus_common::round::RoundsSubmit;
use constellation_consensus_common::round::RoundsUpdate;
use constellation_streams::large_obj::LargeObjID;
use constellation_streams::multicast::MulticastStreamIdx;
use serde::Deserialize;
use serde::Serialize;

use crate::peers::PeerSessionDispatchTypes;
use crate::recv::ConsensusAuthNRecv;
use crate::state::State;

// ISSUE 37: Collapse this trait hierarchy.

/// Base trait for the consensus type trait hierarchy.
pub trait ConsensusBaseTypes {
    /// Type of hash IDs.
    type HashID: Clone + Debug + Display + Hash + HashID + Eq + Send;
    /// Type of configuration object for
    /// [Hash](ConsensusBaseTypes::Hash).
    type HashConfig: Default + for<'a> Deserialize<'a> + Serialize;
    /// Type of errors that can occur creating a
    /// [Hash](ConsensusBaseTypes::Hash).
    type HashCreateError: Debug + Display;
    /// Type of hash algorithms.
    type Hash: Clone
        + Create<Config = Self::HashConfig, CreateError = Self::HashCreateError>
        + HashAlgo<HashID = Self::HashID>
        + Send;
    /// Type of errors that can occur creating batches.
    type BatchError: Debug + Display;
    /// Type of operations.
    type Oper: OperBatch<Self::Hash, BatchError = Self::BatchError> + Send;
    /// Type of consensus seals.
    type Seal: Clone + Send;
    /// Type of [`Encoder`]/[`Decoder`]s for
    /// [`Seal`](ConsensusBaseTypes::Seal).
    type SealCodec: Clone
        + Decoder<Self::Seal>
        + Encoder<Self::Seal>
        + CreateWithParam<
            Self::SealCodecParam,
            CreateError = Self::SealCodecCreateError
        >;
    /// Type errors that can occur creating a
    /// [`SealCodec`](ConsensusBaseTypes::SealCodec).
    type SealCodecCreateError: Debug + Display + ScopedError;
    /// Type of configuration objects for
    /// [`SealCodec`](ConsensusBaseTypes::SealCodec).
    type SealCodecParam: Clone + Default;
}

/// Trait defining the authenticated message type.
pub trait ConsensusMsgTypes<IDTypes, ProtoTypes>: ConsensusBaseTypes
where
    IDTypes: RoundPartyIDTypes<PartyID = MulticastStreamIdx> + PartyTypes,
    IDTypes::Party: for<'a> Deserialize<'a> + Serialize + Send + Sync,
    ProtoTypes: ConsensusProtoMsgTypes<IDTypes::RoundID> {
    /// Type of authenticated messages.
    type AuthNMsg: AuthNed<IDTypes::Party>
        + AuthNedDestruct<IDTypes::Party, ProtoTypes::Msg>;
}

/// Trait for receiving consensus messages.
pub trait ConsensusRecvTypes<IDTypes, ProtoTypes>:
    ConsensusMsgTypes<IDTypes, ProtoTypes>
where
    IDTypes: RoundPartyIDTypes<PartyID = MulticastStreamIdx> + PartyTypes,
    IDTypes::Party: for<'a> Deserialize<'a> + Serialize + Send + Sync,
    IDTypes::RoundID: From<u128> + Into<u128>,
    ProtoTypes: ConsensusProtoMsgTypes<IDTypes::RoundID> {
    /// Type of errors that can occur setting parties.
    type SetPartiesError: Debug + Display + ScopedError;
    /// Type of errors that can occur submitting requests.
    type SubmitError: Debug + Display + ScopedError;
    /// Type of errors that can occur advancing the round.
    type AdvanceError: Debug + Display;
    /// Type of errors that can occur in a time update.
    type TimeUpdateError: Debug + Display;
    /// Type of errors that can occur updating the state.
    type UpdateError: Debug + Display;
    /// Type of inter-round protocol state.
    type Rounds: RoundsRecv<IDTypes, ProtoTypes, Self::Oper>
        + RoundsAdvance<IDTypes::RoundID, AdvanceError = Self::AdvanceError>
        + RoundsUpdate<Self::Oper, UpdateError = Self::UpdateError>
        + RoundsSubmit<Self::HashID, SubmitError = Self::SubmitError>
        + RoundsSetParties<IDTypes, SetPartiesError = Self::SetPartiesError>
        + Rounds<TimeUpdateError = Self::TimeUpdateError>
        + SharedMsgs<MulticastStreamIdx, ProtoTypes::Msg>
        + Send;
}

/// Trait for communication with peers.
pub trait ConsensusPeerTypes<IDTypes, ProtoTypes>:
    ConsensusMsgTypes<IDTypes, ProtoTypes>
where
    IDTypes: RoundPartyIDTypes<PartyID = MulticastStreamIdx> + PartyTypes,
    IDTypes::Party: for<'a> Deserialize<'a> + Serialize + Send + Sync,
    IDTypes::RoundID: From<u128> + Into<u128>,
    ProtoTypes: ConsensusProtoMsgTypes<IDTypes::RoundID> {
    /// Type of peer principals.
    type PeerPrin: Clone + Debug + Display + Eq + Hash + Send + Sync;
    /// Type errors that can occur creating a
    /// [`IDs`](ConsensusPeerTypes::IDs).
    type IDsCreateError: Debug + Display + ScopedError;
    /// Type of configuration objects for
    /// [`IDs`](ConsensusPeerTypes::IDs).
    type IDsConfig: Clone + Default + for<'a> Deserialize<'a> + Serialize + Send;
    /// Type of ID generators used for the large object protocol
    /// instance.
    type IDs: Create<Config = Self::IDsConfig>
        + Iterator<Item = LargeObjID>
        + Send;
    /// Type of authenticated control messages.
    type CtlAuthNMsg: AuthNed<Self::PeerPrin>
        + AuthNedDestruct<
            IDTypes::Party,
            ConsensusCtl<IDTypes::RoundID, Self::HashID, Self::Seal>
        >;
}

/// Top-level consensus component type trait.
pub trait ConsensusTypes:
    ConsensusPeerTypes<Self::IDTypes, Self::ProtoTypes>
    + ConsensusRecvTypes<Self::IDTypes, Self::ProtoTypes>
    + Sized {
    /// Type of contexts.
    type Ctx: 'static + Clone + NSNameCachesCtx + UnsafeModeCtx + Send;
    /// Type of principals.
    type Prin: Clone
        + Display
        + Eq
        + Hash
        + for<'a> Deserialize<'a>
        + Serialize
        + Send
        + Sync;
    /// Type of round IDs.
    type RoundID: Clone + Debug + Display + From<u128> + Into<u128> + Ord + Send;
    /// Type of configuration objects for
    /// [`RoundIDs`](ConsensusTypes::RoundIDs).
    type RoundIDsConfig: Default + for<'a> Deserialize<'a> + Serialize;
    /// Type errors that can occur creating a
    /// [`RoundIDs`](ConsensusTypes::RoundIDs).
    type RoundIDsCreateError: Debug + Display;
    /// Type of ID generators used for the RoundIDs.
    type RoundIDs: Iterator<Item = Self::RoundID>
        + Create<
            Config = Self::RoundIDsConfig,
            CreateError = Self::RoundIDsCreateError
        >;
    /// Type trait instance for the round ID generator.
    type IDTypes: RoundIDGenTypes<
            PartyID = MulticastStreamIdx,
            RoundID = Self::RoundID,
            RoundIDs = Self::RoundIDs
        > + RoundPartyIdxTypes
        + PartyTypes<Party = Self::Prin>
        + Send;
    /// Type of single-round messages.
    type Msg: Clone + Debug + RoundMsg<Self::RoundID> + Send;
    /// Type trait instance for the consensus protocol outbound mailbox.
    type ProtoTypes: ConsensusProtoOutboundTypes<Self::IDTypes, Msg = Self::Msg>
        + Send;
    /// Type of configuration object for epoch generator for the
    /// consensus protocol.
    type ConsensusEpochsConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type of configuration object for session authenticators for the
    /// consensus protocol.
    type ConsensusSessAuthConfig: Clone
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type of configuration object for message authenticators for the
    /// consensus protocol.
    type ConsensusMsgAuthConfig: Clone
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type of configuration object for base
    /// [`DatagramXfrm`](constellation_common::net::DatagramXfrm)s
    /// for UDP sockets for the consensus protocol.
    type ConsensusUDPConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type of configuration object for base
    /// [`DatagramXfrm`](constellation_common::net::DatagramXfrm)s
    /// for Unix sockets for the consensus protocol.
    type ConsensusUnixConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type of configuration object for message encoders for the consensus
    /// protocol.
    type ConsensusEncoderConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type of configuration object for message decoders for the consensus
    /// protocol.
    type ConsensusDecoderConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type trait for the consensus protocol bus.
    type ConsensusBusTypes: MulticastDatagramBusTypes<
            Self::Ctx,
            // ISSUE 37: This might be overly restrictive
            MsgPrin = Self::Prin,
            SessionPrin = Self::Prin,
            OutMsg = Self::Msg,
            AuthNMsg = Self::AuthNMsg,
            MsgAuthConfig = Self::ConsensusMsgAuthConfig,
            EpochsConfig = Self::ConsensusEpochsConfig,
            ResolverConfig = Self::ResolverConfig,
            EncoderConfig = Self::ConsensusEncoderConfig,
            DecoderConfig = Self::ConsensusDecoderConfig,
            UDPConfig = Self::ConsensusUDPConfig,
            UnixConfig = Self::ConsensusUnixConfig,
            SessionAuthConfig = Self::ConsensusSessAuthConfig,
            Recv = ConsensusAuthNRecv<Self::IDTypes, Self::ProtoTypes, Self>,
            Msgs = State<Self::IDTypes, Self::ProtoTypes, Self>
        >;
    /// Type of configuration object for the consensus protocol engine.
    type ConsensusConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type of errors that can occur creating a
    /// [`Consensus`](ConsensusTypes::Consensus).
    type ConsensusCreateError: Debug + Display;
    /// Type of errors that can occur getting the inter-round protocol
    /// state for for [`Consensus`](ConsensusTypes::Consensus).
    type ConsensusRoundsError: Debug + Display;
    /// Type of the consensus protocol engine.
    type Consensus: ConsensusProto<
            Self::IDTypes,
            Config = Self::ConsensusConfig,
            Rounds = Self::Rounds,
            CreateError = Self::ConsensusCreateError,
            RoundsError = Self::ConsensusRoundsError
        >;
    /// Type of the configuration object for the resolver.
    type ResolverConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type of configuration objects for the hash algorithm.
    type PeerHashConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type of configuration object for epoch generator for the
    /// the peer communications.
    type PeerEpochsConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type of configuration object for message authenticators for the
    /// large object protocol for the peer communications.
    type PeerProtoAuthConfig: Clone + for<'a> Deserialize<'a> + Serialize + Send;
    /// Type of configuration object for message authenticators for the
    /// peer communications.
    type PeerMsgAuthConfig: Clone + for<'a> Deserialize<'a> + Serialize + Send;
    /// Type of configuration object for session authenticators for the
    /// peer communications.
    type PeerSessAuthConfig: Clone + for<'a> Deserialize<'a> + Serialize + Send;
    /// Type of configuration object for base
    /// [`DatagramXfrm`](constellation_common::net::DatagramXfrm)s
    /// for UDP sockets for the peer comunications.
    type PeerUDPConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type of configuration object for base
    /// [`DatagramXfrm`](constellation_common::net::DatagramXfrm)s
    /// for Unix sockets for the peer communications.
    type PeerUnixConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize
        + Send;
    /// Type trait for the peer communication bus.
    type PeerBusTypes: DispatchLargeObjBusTypes<
            Self::Ctx,
            SessionPrin = Self::PeerPrin,
            MsgPrin = Self::PeerPrin,
            InMsg = ConsensusCtl<Self::RoundID, Self::HashID, Self::Seal>,
            OutMsg = ConsensusCtl<Self::RoundID, Self::HashID, Self::Seal>,
            EncoderConfig = (),
            DecoderConfig = (),
            AuthNMsg = Self::CtlAuthNMsg,
            IDsConfig = Self::IDsConfig,
            HashConfig = Self::PeerHashConfig,
            UDPConfig = Self::PeerUDPConfig,
            UnixConfig = Self::PeerUnixConfig,
            EpochsConfig = Self::PeerEpochsConfig,
            MsgAuthConfig = Self::PeerMsgAuthConfig,
            SessionAuthConfig = Self::PeerSessAuthConfig,
            LargeObjMsgAuthConfig = Self::PeerProtoAuthConfig,
            DispTypes = PeerSessionDispatchTypes<
                Self::IDTypes,
                Self::ProtoTypes,
                Self
            >
        >;
}
