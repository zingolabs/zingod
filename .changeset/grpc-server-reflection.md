---
default: minor
---

# zingod-grpc: gRPC server reflection, always served

The gRPC listener answers `grpc.reflection.v1` and `v1alpha` `ServerReflectionInfo`, as
lightwalletd does, so `grpcurl <host>:<port> list` and `describe` work with no `.proto` files.
There is no setting: it is answered from the moment the listener binds and takes no work slot.
Its requests are counted under `method="ServerReflectionInfo"`.
