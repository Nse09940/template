//go:build integration

package trip_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	tripv1 "github.com/Nse09940/template/internal/generated/trip/v1"
	rpctrip "github.com/Nse09940/template/internal/grpc/trip"
	"github.com/Nse09940/template/internal/grpc/trip/watchpositions"
	addhttp "github.com/Nse09940/template/internal/http/trip/createposition"
	finishhttp "github.com/Nse09940/template/internal/http/trip/finish"
	"github.com/Nse09940/template/internal/model"
	"github.com/Nse09940/template/internal/usecase/trip/createposition"
	"github.com/Nse09940/template/internal/usecase/trip/finish"
	"github.com/Nse09940/template/internal/usecase/trip/get"
	"github.com/Nse09940/template/internal/usecase/trip/positionstream"
)

func TestWatchCommittedPositionsFromHTTPAndGRPC(t *testing.T) {
	t.Parallel()
	db := newDatabase(t)
	value := activeTrip()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := db.repo.Insert(ctx, value); err != nil {
		t.Fatalf("insert trip: %v", err)
	}

	lookup := get.New(db.repo)
	hub := positionstream.New(lookup, 4)
	observer := &positionObserver{}
	add := createposition.New(db.repo, db.tx, observer, observer, hub, time.Now)
	finishTrip := finish.New(db.repo, db.tx, db.logger, db.observer, db.observer, hub)
	watch := watchpositions.New(hub, time.Second, db.logger)
	server := grpc.NewServer()
	tripv1.RegisterTripServiceServer(server, rpctrip.New(db.logger, nil, lookup, finishTrip, add, nil, watch))
	client := integrationTripClient(t, hub, server)

	var streams [2]tripv1.TripService_WatchTripPositionsClient
	for i := range streams {
		stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: value.ID.String()})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Header(); err != nil {
			t.Fatal(err)
		}
		streams[i] = stream
	}

	// Fail the second SQL statement and let the transaction roll back. The
	// next message on both streams must be the one saved successfully below.
	if _, err := db.pool.Exec(ctx, "ALTER TABLE trip_positions ADD CHECK (latitude <> 42)"); err != nil {
		t.Fatal(err)
	}
	httpAdd := addhttp.New(add, db.logger)
	addViaHTTP(t, ctx, httpAdd, value.ID, 42, value.StartedAt, http.StatusInternalServerError)
	addViaHTTP(t, ctx, httpAdd, value.ID, 56, value.StartedAt, http.StatusCreated)
	added, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{
		TripId:      value.ID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: proto.Float64(57), Longitude: proto.Float64(30)},
		RecordedAt:  timestamppb.New(value.StartedAt.Add(time.Second)),
	})
	if err != nil {
		t.Fatal(err)
	}

	response := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/trips/"+value.ID.String()+"/finish", nil)
	finishhttp.New(finishTrip, db.logger).FinishTrip(response, request, value.ID)
	if response.Code != http.StatusOK {
		t.Fatalf("finish via HTTP: %d %s", response.Code, response.Body)
	}
	for _, stream := range streams {
		httpPoint, err := stream.Recv()
		if err != nil || httpPoint.GetCoordinates().GetLatitude() != 56 || httpPoint.GetTripId() != value.ID.String() {
			t.Fatalf("first watch position = %v, %v, want the committed HTTP point", httpPoint, err)
		}
		rpcPoint, err := stream.Recv()
		if err != nil || !proto.Equal(rpcPoint, added) {
			t.Fatalf("second watch position = %v, %v, want %v", rpcPoint, err, added)
		}
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("stream after HTTP finish returned %v, want EOF", err)
		}
	}
	stored, err := db.repo.ListPositions(ctx, value.ID, model.PositionFilter{})
	if err != nil || len(stored) != 2 || stored[0].Coordinates.Latitude != 56 || stored[1].ID != added.GetId() {
		t.Fatalf("PostgreSQL route = %+v, %v, want the two streamed points", stored, err)
	}
}

func integrationTripClient(t *testing.T, hub *positionstream.Hub, server *grpc.Server) tripv1.TripServiceClient {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve test gRPC: %v", err)
		}
	}()
	t.Cleanup(func() {
		hub.Shutdown()
		server.Stop()
		<-done
	})
	conn, err := grpc.NewClient("passthrough:///trip",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return tripv1.NewTripServiceClient(conn)
}

func addViaHTTP(t *testing.T, ctx context.Context, add *addhttp.Handler, id uuid.UUID, latitude float64, at time.Time, want int) {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"coordinates": map[string]float64{"latitude": latitude, "longitude": 30},
		"recorded_at": at,
	})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/trips/"+id.String()+"/positions", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	add.CreateTripPosition(response, request, id)
	if response.Code != want {
		t.Fatalf("save via HTTP (latitude %v): %d %s, want %d", latitude, response.Code, response.Body, want)
	}
}
