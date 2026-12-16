package chainlib

import (
	"encoding/json"
	"errors"
	"net/http"

	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// NodeRefusal is a node refusing the router itself in its reply to a verification check or a head
// read: HTTP 401, 402 or 403, whatever the body, or gRPC PERMISSION_DENIED (7) or UNAUTHENTICATED
// (16), a gateway's HTTP 401, 402 or 403 in grpc-go's own message included (rulebook Part I §1, class
// C6). It wraps the error the request ended with, so every reader of that error reads it as before,
// and keeps the status and the node's body for the router's refusal path, which counts a refusal a
// boot check or a re-verification met as it counts a client's (rulebook Part I R-I; MAG-6269). Its
// text is the wrapped error's.
type NodeRefusal struct {
	// Status is the HTTP status, else the gRPC code.
	Status int
	// Body is the node's body, or the gRPC status message. It is the vendor's text, untrusted.
	Body []byte
	err  error
}

func (e *NodeRefusal) Error() string { return e.err.Error() }
func (e *NodeRefusal) Unwrap() error { return e.err }

// RefusalOf is the node's refusal of the router that err carries, or nil.
func RefusalOf(err error) *NodeRefusal {
	var refusal *NodeRefusal
	if errors.As(err, &refusal) {
		return refusal
	}
	return nil
}

// refusedBy is err marked as refusal, the node's refusal its request met; err as it is when refusal
// is nil, err is nil or err already carries one.
func refusedBy(refusal *NodeRefusal, err error) error {
	if refusal == nil || err == nil || RefusalOf(err) != nil {
		return err
	}
	return &NodeRefusal{Status: refusal.Status, Body: refusal.Body, err: err}
}

// sendRefusal reads the error a request to the node failed with for the node's refusal of the
// router: either HTTP error type the router produces (rpcclient.HTTPError from the chainlib proxies,
// *routersession.HTTPStatusError from the direct senders), found through wrapping, with status 401,
// 402 or 403; or a gRPC status that refuses the router (common.GRPCStatusRefusesRouter). The status
// decides alone: no vendor wording is read (R-0.2).
func sendRefusal(err error) *NodeRefusal {
	if err == nil {
		return nil
	}
	if refusal := RefusalOf(err); refusal != nil {
		return refusal
	}
	var clientStatus rpcclient.HTTPError
	if errors.As(err, &clientStatus) {
		if common.RESTStatusRefusesRouter(clientStatus.StatusCode) {
			return &NodeRefusal{Status: clientStatus.StatusCode, Body: clientStatus.Body}
		}
		return nil
	}
	var directStatus *routersession.HTTPStatusError
	if errors.As(err, &directStatus) && directStatus != nil {
		if common.RESTStatusRefusesRouter(directStatus.StatusCode) {
			return &NodeRefusal{Status: directStatus.StatusCode, Body: directStatus.Body}
		}
		return nil
	}
	if st, ok := status.FromError(err); ok {
		if code, refused := common.GRPCStatusRefusesRouter(int(st.Code()), st.Message()); refused {
			return &NodeRefusal{Status: code, Body: []byte(st.Message())}
		}
	}
	return nil
}

// replyRefusal reads a reply a proxy handed back without an error for the node's refusal of the
// router: on gRPC, the node's status the proxy carries as the reply (grpcNodeErrorReply); on any
// other interface, an HTTP status of 401, 402 or 403, which a REST proxy hands back as a reply.
func replyRefusal(reply *RelayReplyWrapper, chainMessage ChainMessageForSend) *NodeRefusal {
	if reply == nil {
		return nil
	}
	var data []byte
	if reply.RelayReply != nil {
		data = reply.RelayReply.Data
	}
	if _, isGrpc := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage); isGrpc {
		if reply.StatusCode == http.StatusOK {
			return nil
		}
		nodeError := GrpcNodeErrorResponse{ErrorCode: uint32(reply.StatusCode)}
		_ = json.Unmarshal(data, &nodeError)
		if code, refused := common.GRPCStatusRefusesRouter(int(nodeError.ErrorCode), nodeError.ErrorMessage); refused {
			return &NodeRefusal{Status: code, Body: []byte(nodeError.ErrorMessage)}
		}
		return nil
	}
	if common.RESTStatusRefusesRouter(reply.StatusCode) {
		return &NodeRefusal{Status: reply.StatusCode, Body: data}
	}
	return nil
}
