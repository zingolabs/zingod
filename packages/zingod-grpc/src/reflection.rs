//! gRPC server reflection (`grpc.reflection.v1` + `v1alpha`): `CompactTxStreamer`'s descriptors
//! for clients holding no `.proto` (grpcurl, grpcui), as lightwalletd serves them
//!
//! - always served, from bind on (static bytes: no routes, no index read, no work slot)
//! - bidi: each request answered as it arrives, so its body reaches here streamed (`guard.rs`)

use std::convert::Infallible;

use http::{Request, Response};
use tonic::body::Body;
use tonic_reflection::server::Builder;
use tower::util::BoxCloneSyncService;
use tower::ServiceExt as _;

const V1: &str = "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo";
const V1ALPHA: &str = "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo";

/// Both versions' one method (= its `method` metric label)
pub(crate) const METHOD: &str = "ServerReflectionInfo";

/// One request message's cap: a symbol or file name (tonic's default = 4 MiB, buffered whole)
const MAX_REQUEST_MESSAGE: usize = 4 * 1024;

const DESCRIPTORS_DECODE: &str = "zingod-proto's build-time descriptor set decodes";

/// Reflection protocol a path names (same messages, two package names: tools ask either)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Version {
    V1,
    V1Alpha,
}

impl Version {
    pub(crate) fn of(path: &str) -> Option<Self> {
        match path {
            V1 => Some(Self::V1),
            V1ALPHA => Some(Self::V1Alpha),
            _ => None,
        }
    }
}

type Server = BoxCloneSyncService<Request<Body>, Response<Body>, Infallible>;

/// tonic-reflection's servers over [`zingod_proto::FILE_DESCRIPTOR_SET`] + reflection's own
pub(crate) struct Reflection {
    v1: Server,
    v1alpha: Server,
}

impl Reflection {
    pub(crate) fn new() -> Self {
        let described = || {
            Builder::configure()
                .register_encoded_file_descriptor_set(zingod_proto::FILE_DESCRIPTOR_SET)
        };
        let v1 = described().build_v1().expect(DESCRIPTORS_DECODE);
        let v1alpha = described().build_v1alpha().expect(DESCRIPTORS_DECODE);
        Self {
            v1: Server::new(v1.max_decoding_message_size(MAX_REQUEST_MESSAGE)),
            v1alpha: Server::new(v1alpha.max_decoding_message_size(MAX_REQUEST_MESSAGE)),
        }
    }

    pub(crate) async fn answer(&self, version: Version, request: Request<Body>) -> Response<Body> {
        let server = match version {
            Version::V1 => self.v1.clone(),
            Version::V1Alpha => self.v1alpha.clone(),
        };
        match server.oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        }
    }
}
