package grpcserver

import (
	"context"
	"net"

	transactionv1 "github.com/eventplatform/microservices/api/proto/transaction/v1"
	"github.com/eventplatform/microservices/internal/service"
	"github.com/google/uuid"
	"google.golang.org/grpc"
)

type Server struct {
	transactionv1.UnimplementedIngestionServiceServer
	ingestion *service.IngestionService
}

func New(ingestion *service.IngestionService) *Server {
	return &Server{ingestion: ingestion}
}

func (s *Server) IngestTransaction(ctx context.Context, req *transactionv1.IngestTransactionRequest) (*transactionv1.IngestTransactionResponse, error) {
	tx := req.GetTransaction()
	if tx.GetId() == "" {
		tx.Id = uuid.New().String()
	}

	event := service.EventFromProto(tx)
	id, err := s.ingestion.Ingest(ctx, event)
	if err != nil {
		return nil, err
	}

	return &transactionv1.IngestTransactionResponse{
		Id:     id,
		Status: "accepted",
	}, nil
}

func (s *Server) IngestBatch(ctx context.Context, req *transactionv1.IngestBatchRequest) (*transactionv1.IngestBatchResponse, error) {
	accepted, rejected := int32(0), int32(0)

	for _, tx := range req.GetTransactions() {
		if tx.GetId() == "" {
			tx.Id = uuid.New().String()
		}
		event := service.EventFromProto(tx)
		if _, err := s.ingestion.Ingest(ctx, event); err != nil {
			rejected++
		} else {
			accepted++
		}
	}

	return &transactionv1.IngestBatchResponse{
		Accepted: accepted,
		Rejected: rejected,
	}, nil
}

func ListenAndServe(addr string, srv *Server) (*grpc.Server, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}

	grpcSrv := grpc.NewServer()
	transactionv1.RegisterIngestionServiceServer(grpcSrv, srv)

	go func() {
		_ = grpcSrv.Serve(lis)
	}()

	return grpcSrv, nil
}
