// Package rpc is the node-to-node RPC layer: gRPC transport with a gob
// codec (so no protoc / generated code is needed), helpers to serve
// handlers and dial peers by node ID, and a small fault-injection layer
// (FaultTable) used by the chaos harness to create partitions and latency.
//
// # Defining an RPC
//
// Requests and responses are plain Go structs with exported fields
// (anything encoding/gob can encode; interface-typed fields need
// gob.Register). A method is identified by its full gRPC name
// "/<service>/<method>":
//
//	type PingReq struct{ N int }
//	type PingResp struct{ N int }
//
//	srv := rpc.NewServer(nodeID, faults)
//	rpc.Handle(srv, "/distsql.Test/Ping", func(ctx context.Context, r *PingReq) (*PingResp, error) {
//		return &PingResp{N: r.N + 1}, nil
//	})
//	addr, _ := srv.Start("127.0.0.1:0")
//
//	peers := rpc.NewPeers(myID, faults)
//	peers.SetAddr(nodeID, addr)
//	resp, err := rpc.Call[PingReq, PingResp](ctx, peers, nodeID, "/distsql.Test/Ping", &PingReq{N: 1})
//
// # Fault injection
//
// Every node process owns one FaultTable. It is consulted on the client
// side (outbound: self -> target) and on the server side (inbound:
// caller -> self; the caller's node ID travels in the "x-distsql-node"
// metadata header). A dropped call fails immediately with
// codes.Unavailable; latency rules sleep before the call proceeds.
// Because both directions are checked locally, a symmetric partition
// only needs rules installed on one side, but the chaos harness normally
// installs the same rules on every node.
//
// The table can be changed at runtime either in-process (methods on
// FaultTable) or remotely through the admin RPCs "/distsql.Admin/SetFaults"
// and "/distsql.Admin/GetFaults" (see SetFaults / GetFaults helpers).
// Admin RPCs are never subject to fault rules, so a harness can always
// heal a node.
package rpc

import (
	"bytes"
	"encoding/gob"

	"google.golang.org/grpc/encoding"
)

// CodecName is the gRPC content-subtype used by all distsql RPCs.
const CodecName = "gob"

// Codec is the gob encoding.Codec. Each message is encoded standalone
// (fresh encoder per message), which costs some type-descriptor bytes
// but keeps messages independent.
type Codec struct{}

func (Codec) Marshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (Codec) Unmarshal(data []byte, v any) error {
	return gob.NewDecoder(bytes.NewReader(data)).Decode(v)
}

func (Codec) Name() string { return CodecName }

func init() { encoding.RegisterCodec(Codec{}) }
