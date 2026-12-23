package refresh

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
)

type fakeRefreshControl struct {
	ateapi.UnimplementedControlServer
	mu        sync.Mutex
	templates map[string]*ateapi.ActorTemplate
	actors    []*ateapi.Actor
	tags      []*ateapi.Tag
	deleted   []string
}

func (f *fakeRefreshControl) GetAtespace(_ context.Context, req *ateapi.GetAtespaceRequest) (*ateapi.Atespace, error) {
	return &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{Name: req.GetAtespace().GetName()}}, nil
}

func (f *fakeRefreshControl) ListActorTemplates(_ context.Context, _ *ateapi.ListActorTemplatesRequest) (*ateapi.ListActorTemplatesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*ateapi.ActorTemplate, 0, len(f.templates))
	for _, t := range f.templates {
		out = append(out, t)
	}
	return &ateapi.ListActorTemplatesResponse{ActorTemplates: out}, nil
}

func (f *fakeRefreshControl) ListWorkers(_ context.Context, _ *ateapi.ListWorkersRequest) (*ateapi.ListWorkersResponse, error) {
	return &ateapi.ListWorkersResponse{
		Workers: []*ateapi.Worker{{
			WorkerNamespace: "substrate-ci-runners",
			WorkerPool:      "ci-runners",
			Labels:          map[string]string{"workload": "ci-runners"},
			Status:          &ateapi.WorkerStatus{State: ateapi.WorkerState_WORKER_STATE_ACTIVE},
		}},
	}, nil
}

func (f *fakeRefreshControl) ListActors(_ context.Context, _ *ateapi.ListActorsRequest) (*ateapi.ListActorsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &ateapi.ListActorsResponse{Actors: f.actors}, nil
}

func (f *fakeRefreshControl) ListTags(_ context.Context, _ *ateapi.ListTagsRequest) (*ateapi.ListTagsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &ateapi.ListTagsResponse{Tags: f.tags}, nil
}

func (f *fakeRefreshControl) CreateActorTemplate(_ context.Context, req *ateapi.CreateActorTemplateRequest) (*ateapi.ActorTemplate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	tpl := req.GetActorTemplate()
	name := tpl.GetMetadata().GetName()
	stored := &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{
			Atespace:   tpl.GetMetadata().GetAtespace(),
			Name:       name,
			Uid:        "uid-" + name,
			CreateTime: timestamppb.New(time.Now()),
		},
		Status: &ateapi.ActorTemplateStatus{
			GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{
				GoldenTag: &ateapi.ObjectRef{Name: "golden-" + name},
			},
		},
	}
	f.templates[name] = stored
	return stored, nil
}

func (f *fakeRefreshControl) GetActorTemplate(_ context.Context, req *ateapi.GetActorTemplateRequest) (*ateapi.ActorTemplate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.templates[req.GetActorTemplate().GetName()], nil
}

func (f *fakeRefreshControl) DeleteActorTemplate(_ context.Context, req *ateapi.DeleteActorTemplateRequest) (*ateapi.ActorTemplate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name := req.GetActorTemplate().GetName()
	f.deleted = append(f.deleted, name)
	delete(f.templates, name)
	return &ateapi.ActorTemplate{}, nil
}

func startFakeRefreshControl(t *testing.T, svc ateapi.ControlServer) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	ateapi.RegisterControlServer(srv, svc)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestRunKeepsPreviousTaggedTemplateUntilReplacementHasReadyTag(t *testing.T) {
	oldTime := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	oldName := "ci-runner-gs-old111111111"
	fake := &fakeRefreshControl{
		templates: map[string]*ateapi.ActorTemplate{
			oldName: {
				Metadata: &ateapi.ResourceMetadata{Name: oldName, Uid: "uid-old", CreateTime: timestamppb.New(oldTime)},
				Status: &ateapi.ActorTemplateStatus{
					GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{
						GoldenTag: &ateapi.ObjectRef{Name: "golden-old"},
					},
				},
			},
		},
		tags: []*ateapi.Tag{{
			Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-t-1-abcdef012345-1700000000"},
			Status: &ateapi.TagStatus{
				ActorTemplateUid: "uid-old",
				Snapshot: &ateapi.Snapshot{
					DurableSnapshot: &ateapi.SnapshotStorage{
						State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
					},
				},
			},
		}},
	}
	conn := startFakeRefreshControl(t, fake)

	cfg := DefaultConfig()
	cfg.ImageRepo = "org/repo/seed"
	cfg.TagPrefix = "ci-runner-t-"
	cfg.PollInterval = time.Millisecond

	rec, err := New(cfg, conn, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	digest := "sha256:" + strings.Repeat("b", 64)
	rec.resolveDigest = func(context.Context) (string, error) { return digest, nil }

	// First run creates replacement template, but must NOT retire oldName because
	// the replacement template has no completed tag yet.
	if err := rec.Run(context.Background()); err != nil {
		t.Fatalf("Run 1: %v", err)
	}
	if len(fake.deleted) != 0 {
		t.Fatalf("expected old tagged template kept until replacement has tag, deleted=%v", fake.deleted)
	}

	// Find replacement UID and attach a COMPLETED tag to it.
	_, newName, err := BuildTemplate(cfg, digest)
	if err != nil {
		t.Fatalf("BuildTemplate: %v", err)
	}
	fake.mu.Lock()
	newUID := fake.templates[newName].GetMetadata().GetUid()
	fake.tags = append(fake.tags, &ateapi.Tag{
		Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-t-1-fedcba987654-1700001000"},
		Status: &ateapi.TagStatus{
			ActorTemplateUid: newUID,
			Snapshot: &ateapi.Snapshot{
				DurableSnapshot: &ateapi.SnapshotStorage{
					State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
				},
			},
		},
	})
	// Attach an active actor to oldName: retirement must still wait until actor finishes.
	fake.actors = []*ateapi.Actor{{
		Metadata:      &ateapi.ResourceMetadata{Name: "tag-refresh-1234"},
		ActorTemplate: &ateapi.ObjectRef{Name: oldName},
	}}
	fake.mu.Unlock()

	if err := rec.Run(context.Background()); err != nil {
		t.Fatalf("Run 2 (active actor): %v", err)
	}
	if len(fake.deleted) != 0 {
		t.Fatalf("expected old template kept while active actor references it, deleted=%v", fake.deleted)
	}

	// Once active actors clear and replacement has a completed tag, oldName retires cleanly.
	fake.mu.Lock()
	fake.actors = nil
	fake.mu.Unlock()

	if err := rec.Run(context.Background()); err != nil {
		t.Fatalf("Run 3 (retire): %v", err)
	}
	if len(fake.deleted) != 1 || fake.deleted[0] != oldName {
		t.Fatalf("expected %s retired, deleted=%v", oldName, fake.deleted)
	}
}
