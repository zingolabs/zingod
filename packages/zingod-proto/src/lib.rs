//! Tonic-generated lightwallet `CompactTxStreamer` service + compact formats, zebrad's indexer
//! service, gRPC framing

#![forbid(unsafe_code)]

pub mod frame;
pub mod proto;

/// Vendored lightwallet-protocol release (`LightdInfo.lightwalletProtocolVersion`), e.g. `v0.5.0`
pub const LIGHTWALLET_PROTOCOL_VERSION: &str = env!("LIGHTWALLET_PROTOCOL_VERSION");

/// Encoded `FileDescriptorSet` of `service.proto` + `compact_formats.proto`, comments included
/// (what gRPC server reflection answers from)
pub const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/service/descriptor_set.bin"));
