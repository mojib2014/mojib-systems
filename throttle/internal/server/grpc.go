package server

import (
	"context"

	throttlev1 "github.com/mojibmohammad/mojib-systems/throttle/internal/gen/throttle/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GRPCServer adapts the Service to the generated gRPC contract.
type GRPCServer struct {
	throttlev1.UnimplementedThrottleServer
	svc *Service
}

// NewGRPCServer constructs the adapter.
func NewGRPCServer(svc *Service) *GRPCServer {
	return &GRPCServer{svc: svc}
}

// Check implements throttle.v1.Throttle.Check.
func (g *GRPCServer) Check(ctx context.Context, req *throttlev1.CheckRequest) (*throttlev1.CheckResponse, error) {
	out, err := g.svc.Check(ctx, CheckInput{
		Key:       req.GetKey(),
		Limit:     req.GetLimit(),
		WindowMS:  req.GetWindowMs(),
		Algorithm: req.GetAlgorithm(),
		Cost:      req.GetCost(),
	})
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return &throttlev1.CheckResponse{
		Allowed:      out.Allowed,
		Remaining:    out.Remaining,
		ResetAfterMs: out.ResetAfterMS,
		Algorithm:    out.Algorithm,
		Degraded:     out.Degraded,
	}, nil
}

// AcquireLock implements throttle.v1.Throttle.AcquireLock.
func (g *GRPCServer) AcquireLock(ctx context.Context, req *throttlev1.AcquireLockRequest) (*throttlev1.AcquireLockResponse, error) {
	out, err := g.svc.AcquireLock(ctx, LockInput{
		Name:  req.GetName(),
		TTLMS: req.GetTtlMs(),
		Kind:  req.GetKind(),
	})
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return &throttlev1.AcquireLockResponse{Ok: out.OK, Kind: out.Kind, Token: out.Token, Value: out.Value}, nil
}

// ReleaseLock implements throttle.v1.Throttle.ReleaseLock.
func (g *GRPCServer) ReleaseLock(ctx context.Context, req *throttlev1.ReleaseLockRequest) (*throttlev1.ReleaseLockResponse, error) {
	out, err := g.svc.ReleaseLock(ctx, LockInput{
		Name:  req.GetName(),
		Kind:  req.GetKind(),
		Token: req.GetToken(),
		Value: req.GetValue(),
	})
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return &throttlev1.ReleaseLockResponse{Ok: out.OK}, nil
}

// FencedWrite implements throttle.v1.Throttle.FencedWrite.
func (g *GRPCServer) FencedWrite(ctx context.Context, req *throttlev1.FencedWriteRequest) (*throttlev1.FencedWriteResponse, error) {
	accepted, err := g.svc.FencedWrite(ctx, req.GetName(), req.GetToken(), req.GetState())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &throttlev1.FencedWriteResponse{Accepted: accepted}, nil
}

// LockState implements throttle.v1.Throttle.LockState.
func (g *GRPCServer) LockState(ctx context.Context, req *throttlev1.LockStateRequest) (*throttlev1.LockStateResponse, error) {
	state, token, err := g.svc.LockState(ctx, req.GetName())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &throttlev1.LockStateResponse{State: state, Token: token}, nil
}

// Health implements throttle.v1.Throttle.Health.
func (g *GRPCServer) Health(ctx context.Context, _ *throttlev1.HealthRequest) (*throttlev1.HealthResponse, error) {
	ok, detail := g.svc.Health(ctx)
	if !ok {
		return nil, status.Error(codes.Unavailable, detail)
	}
	return &throttlev1.HealthResponse{Ok: true, Redis: detail, FailMode: failModeName(g.svc)}, nil
}
