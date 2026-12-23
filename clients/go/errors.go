package surgewave

import (
	"errors"
	"fmt"
)

var (
	// ErrConnectionLost says that no broker could be reached, or that the connection ended before the answer came. A
	// record whose send fails with it may or may not have been written.
	ErrConnectionLost = errors.New("connection lost")
	// ErrTimeout says that the answer did not come within [Config.RequestTimeout]. A record whose send fails with it
	// may or may not have been written.
	ErrTimeout = errors.New("no answer in time")
	// ErrClosed says that the client, producer or consumer has been closed.
	ErrClosed = errors.New("closed")
	// ErrProtocol says that the bytes of an answer are not what the protocol says they are.
	ErrProtocol = errors.New("not the Surgewave native protocol")
)

// ErrorCode is a broker's reason to refuse a request.
type ErrorCode uint16

// The codes that this client acts on or a caller is likely to meet.
const (
	UnknownError              ErrorCode = 1
	InvalidRequest            ErrorCode = 2
	TopicNotFound             ErrorCode = 3
	PartitionNotFound         ErrorCode = 4
	NotLeader                 ErrorCode = 5
	AuthenticationFailed      ErrorCode = 6
	AuthorizationFailed       ErrorCode = 7
	InvalidOffset             ErrorCode = 8
	MessageTooLarge           ErrorCode = 9
	GroupNotFound             ErrorCode = 10
	RebalanceInProgress       ErrorCode = 11
	InvalidSession            ErrorCode = 12
	Timeout                   ErrorCode = 13
	MemberIDRequired          ErrorCode = 14
	UnknownMemberID           ErrorCode = 15
	IllegalGeneration         ErrorCode = 16
	InconsistentGroupProtocol ErrorCode = 17
	GroupNotEmpty             ErrorCode = 18
	GroupAuthorizationFailed  ErrorCode = 19
	NotCoordinator            ErrorCode = 20
	CoordinatorNotAvailable   ErrorCode = 21
	InternalError             ErrorCode = 22
	NotController             ErrorCode = 23
	InvalidRecord             ErrorCode = 24
	NotEnoughReplicas         ErrorCode = 25
	NotEnoughReplicasAfter    ErrorCode = 26
	InvalidConfig             ErrorCode = 50
)

var codeNames = map[ErrorCode]string{
	UnknownError: "unknown error", InvalidRequest: "invalid request", TopicNotFound: "topic not found",
	PartitionNotFound: "partition not found", NotLeader: "not the leader", AuthenticationFailed: "authentication failed",
	AuthorizationFailed: "authorization failed", InvalidOffset: "invalid offset", MessageTooLarge: "message too large",
	GroupNotFound: "group not found", RebalanceInProgress: "rebalance in progress", InvalidSession: "invalid session",
	Timeout: "timeout", MemberIDRequired: "member id required", UnknownMemberID: "unknown member id",
	IllegalGeneration: "illegal generation", InconsistentGroupProtocol: "inconsistent group protocol",
	GroupNotEmpty: "group not empty", GroupAuthorizationFailed: "group authorization failed",
	NotCoordinator: "not the coordinator", CoordinatorNotAvailable: "coordinator not available",
	InternalError: "internal error", NotController: "not the controller", InvalidRecord: "invalid record",
	NotEnoughReplicas: "not enough replicas", NotEnoughReplicasAfter: "not enough replicas after the append",
	InvalidConfig: "invalid config",
}

func (c ErrorCode) String() string {
	if name, known := codeNames[c]; known {
		return name
	}
	return fmt.Sprintf("error %d", uint16(c))
}

// BrokerError is a request the broker refused.
type BrokerError struct {
	Code    ErrorCode
	Message string
}

func (e *BrokerError) Error() string {
	if e.Message == "" {
		return e.Code.String()
	}
	return e.Code.String() + ": " + e.Message
}

// Is makes errors.Is(err, &BrokerError{Code: c}) ask for the code.
func (e *BrokerError) Is(target error) bool {
	other, ok := target.(*BrokerError)
	return ok && other.Code == e.Code && (other.Message == "" || other.Message == e.Message)
}

func codeOf(err error) ErrorCode {
	var refused *BrokerError
	if errors.As(err, &refused) {
		return refused.Code
	}
	return 0
}
