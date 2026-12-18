package containerd

import (
	"context"
	"encoding/json"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/containerd/containerd/v2/core/content"
	c8dimages "github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/snapshots"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	cerrdefs "github.com/containerd/errdefs"
	"github.com/containerd/log/logtest"
	"github.com/containerd/platforms"
	imagetypes "github.com/moby/moby/api/types/image"
	"github.com/moby/moby/v2/daemon/container"
	"github.com/moby/moby/v2/daemon/server/imagebackend"
	"github.com/moby/moby/v2/internal/testutil/specialimage"
	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/identity"
	"github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"gotest.tools/v3/assert"
	is "gotest.tools/v3/assert/cmp"
)

func imagesFromIndex(index ...*ocispec.Index) []c8dimages.Image {
	var imgs []c8dimages.Image
	for _, idx := range index {
		for _, desc := range idx.Manifests {
			imgs = append(imgs, c8dimages.Image{
				Name:   desc.Annotations[c8dimages.AnnotationImageName],
				Target: desc,
			})
		}
	}
	return imgs
}

func BenchmarkImageList(b *testing.B) {
	populateStore := func(ctx context.Context, is *ImageService, dir string,
		count int,
		// % chance for each image to spawn containers
		containerChance int,
		// Maximum container count if the image is decided to spawn containers (chance above)
		maxContainerCount int,
	) {
		// Use constant seed for reproducibility
		src := rand.NewSource(1982731263716)

		for i := range count {
			platform := platforms.DefaultSpec()

			// 20% is other architecture than the host
			if i%5 == 0 {
				platform.Architecture = "other"
			}

			idx, err := specialimage.RandomSinglePlatform(dir, platform, src)
			assert.NilError(b, err)

			r1 := int(src.Int63())
			r2 := int(src.Int63())

			imgs := imagesFromIndex(idx)
			for _, desc := range imgs {
				_, err := is.images.Create(ctx, desc)
				assert.NilError(b, err)

				if r1%100 >= containerChance {
					continue
				}

				containersCount := r2 % maxContainerCount
				for range containersCount {
					id := digest.FromString(desc.Name + strconv.Itoa(i)).String()

					target := desc.Target
					is.containers.Add(id, &container.Container{
						ID:            id,
						ImageManifest: &target,
					})
				}
			}
		}
	}

	for _, count := range []int{10, 100, 1000} {
		csDir := b.TempDir()

		ctx := namespaces.WithNamespace(b.Context(), "testing-"+strconv.Itoa(count))

		cs := &delayedStore{
			store:    &blobsDirContentStore{blobs: filepath.Join(csDir, "blobs/sha256")},
			overhead: 500 * time.Microsecond,
		}

		imgSvc := fakeImageService(b, ctx, cs)

		// Every generated image has a 10% chance to spawn up to 5 containers
		const containerChance = 10
		const maxContainerCount = 5
		populateStore(ctx, imgSvc, csDir, count, containerChance, maxContainerCount)

		b.Run(strconv.Itoa(count)+"-images", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				_, err := imgSvc.Images(ctx, imagebackend.ListOptions{All: true, SharedSize: true})
				assert.NilError(b, err)
			}
		})
	}
}

func TestImageListCheckTotalSize(t *testing.T) {
	ctx := namespaces.WithNamespace(t.Context(), "testing")

	blobsDir := t.TempDir()
	cs := &blobsDirContentStore{blobs: filepath.Join(blobsDir, "blobs/sha256")}

	twoplatform, mfstsDescs, err := specialimage.MultiPlatform(blobsDir, "test:latest", []ocispec.Platform{
		{OS: "linux", Architecture: "arm64"},
		{OS: "linux", Architecture: "amd64"},
	})
	assert.NilError(t, err)

	ctx = logtest.WithT(ctx, t)
	service := fakeImageService(t, ctx, cs)

	img, err := service.images.Create(ctx, imagesFromIndex(twoplatform)[0])
	assert.NilError(t, err)

	all, err := service.Images(ctx, imagebackend.ListOptions{Manifests: true, SharedSize: true})
	assert.NilError(t, err)

	assert.Check(t, is.Len(all, 1))
	assert.Check(t, is.Len(all[0].Manifests, 2))

	// TODO: The test snapshotter doesn't do anything, so the size is always 0.
	assert.Check(t, is.Equal(all[0].Manifests[0].ImageData.Size.Unpacked, int64(0)))
	assert.Check(t, is.Equal(all[0].Manifests[1].ImageData.Size.Unpacked, int64(0)))

	mfstArm64 := mfstsDescs[0]
	mfstAmd64 := mfstsDescs[1]

	indexSize := blobSize(t, ctx, cs, twoplatform.Manifests[0].Digest)
	arm64ManifestSize := blobSize(t, ctx, cs, mfstArm64.Digest)
	amd64ManifestSize := blobSize(t, ctx, cs, mfstAmd64.Digest)

	var arm64Mfst, amd64Mfst ocispec.Manifest
	assert.NilError(t, readJSON(ctx, cs, mfstArm64, &arm64Mfst))
	assert.NilError(t, readJSON(ctx, cs, mfstAmd64, &amd64Mfst))

	// MultiPlatform should produce a single layer. If these fail, the test needs to be adjusted.
	assert.Assert(t, is.Len(arm64Mfst.Layers, 1))
	assert.Assert(t, is.Len(amd64Mfst.Layers, 1))

	arm64ConfigSize := blobSize(t, ctx, cs, arm64Mfst.Config.Digest)
	amd64ConfigSize := blobSize(t, ctx, cs, amd64Mfst.Config.Digest)

	arm64LayerSize := blobSize(t, ctx, cs, arm64Mfst.Layers[0].Digest)
	amd64LayerSize := blobSize(t, ctx, cs, amd64Mfst.Layers[0].Digest)

	allTotalSize := indexSize +
		arm64ManifestSize + amd64ManifestSize +
		arm64ConfigSize + amd64ConfigSize +
		arm64LayerSize + amd64LayerSize

	assert.Check(t, is.Equal(all[0].Size, allTotalSize-indexSize))

	assert.Check(t, is.Equal(all[0].Manifests[0].Size.Content, arm64ManifestSize+arm64ConfigSize+arm64LayerSize))
	assert.Check(t, is.Equal(all[0].Manifests[1].Size.Content, amd64ManifestSize+amd64ConfigSize+amd64LayerSize))

	// TODO: This should also include the Size.Unpacked, but the test snapshotter doesn't do anything yet
	assert.Check(t, is.Equal(all[0].Manifests[0].Size.Total, amd64ManifestSize+amd64ConfigSize+amd64LayerSize))
	assert.Check(t, is.Equal(all[0].Manifests[1].Size.Total, amd64ManifestSize+amd64ConfigSize+amd64LayerSize))

	t.Run("without layers", func(t *testing.T) {
		var layers []ocispec.Descriptor
		err = service.walkPresentChildren(ctx, img.Target, func(ctx context.Context, desc ocispec.Descriptor) error {
			if c8dimages.IsLayerType(desc.MediaType) {
				layers = append(layers, desc)
			}
			return nil
		})
		assert.NilError(t, err)

		for _, layer := range layers {
			err := cs.Delete(ctx, layer.Digest)
			assert.NilError(t, err, "failed to delete layer %s", layer.Digest)
		}

		all, err := service.Images(ctx, imagebackend.ListOptions{Manifests: true, SharedSize: true})
		assert.NilError(t, err)

		assert.Assert(t, is.Len(all, 1))
		assert.Check(t, is.Equal(all[0].Size, allTotalSize-indexSize-arm64LayerSize-amd64LayerSize))

		assert.Assert(t, is.Len(all[0].Manifests, 2))
		assert.Check(t, is.Equal(all[0].Manifests[0].Size.Content, arm64ManifestSize+arm64ConfigSize))
		assert.Check(t, is.Equal(all[0].Manifests[1].Size.Content, amd64ManifestSize+amd64ConfigSize))
	})
}

func TestImageDiskUsageWithIndexTarget(t *testing.T) {
	ctx := namespaces.WithNamespace(t.Context(), "testing-"+t.Name())

	blobsDir := t.TempDir()
	idx, _, err := specialimage.MultiPlatform(blobsDir, "test:latest", []ocispec.Platform{
		{OS: "linux", Architecture: "arm64"},
		{OS: "linux", Architecture: "amd64"},
	})
	assert.NilError(t, err)

	cs := &blobsDirContentStore{blobs: filepath.Join(blobsDir, "blobs/sha256")}
	service := fakeImageService(t, ctx, cs)

	img, err := service.images.Create(ctx, imagesFromIndex(idx)[0])
	assert.NilError(t, err)

	var expected int64
	visited := map[digest.Digest]struct{}{}
	err = service.walkPresentChildren(ctx, img.Target, func(_ context.Context, desc ocispec.Descriptor) error {
		if _, ok := visited[desc.Digest]; ok {
			return nil
		}
		visited[desc.Digest] = struct{}{}

		expected += desc.Size
		return nil
	})
	assert.NilError(t, err)

	usage, err := service.ImageDiskUsage(ctx)
	assert.NilError(t, err)
	assert.Check(t, is.Equal(usage, expected))
}

func blobSize(t *testing.T, ctx context.Context, cs content.Store, dgst digest.Digest) int64 {
	info, err := cs.Info(ctx, dgst)
	assert.NilError(t, err)
	return info.Size
}

func TestImageListIdentityUsesCacheOnly(t *testing.T) {
	ctx := namespaces.WithNamespace(t.Context(), "testing-"+t.Name())

	blobsDir := t.TempDir()
	idx, err := specialimage.MultiLayer(blobsDir)
	assert.NilError(t, err)

	cs := &blobsDirContentStore{blobs: filepath.Join(blobsDir, "blobs/sha256")}
	service := fakeImageService(t, ctx, cs)

	_, err = service.images.Create(ctx, imagesFromIndex(idx)[0])
	assert.NilError(t, err)

	all, err := service.Images(ctx, imagebackend.ListOptions{Identity: true})
	assert.NilError(t, err)
	assert.Check(t, is.Len(all, 1))
	assert.Check(t, is.Len(all[0].Manifests, 1))
	assert.Check(t, all[0].Manifests[0].ImageData != nil)
	assert.Check(t, all[0].Manifests[0].ImageData.Identity == nil)
}

func TestImageListIdentityIsManifestScoped(t *testing.T) {
	ctx := namespaces.WithNamespace(t.Context(), "testing-"+t.Name())

	blobsDir := t.TempDir()
	idx, err := specialimage.MultiLayer(blobsDir)
	assert.NilError(t, err)

	cs := &blobsDirContentStore{blobs: filepath.Join(blobsDir, "blobs/sha256")}
	service := fakeImageService(t, ctx, cs)

	img, err := service.images.Create(ctx, imagesFromIndex(idx)[0])
	assert.NilError(t, err)

	summary, err := service.multiPlatformSummary(ctx, img, matchAnyWithPreference(platforms.Default(), nil))
	assert.NilError(t, err)
	assert.Assert(t, is.Len(summary.manifestIdentityRefs, 1))

	var ref manifestIdentityRef
	for _, candidate := range summary.manifestIdentityRefs {
		ref = candidate
		break
	}

	key := imageIdentityCacheKey(img.Target.Digest.String(), ref.manifest.Target().Digest.String(), platforms.FormatAll(ref.platform))
	assert.NilError(t, service.updateImageIdentityCache(ctx, key, &imagetypes.SignatureIdentity{Name: "cached"}, time.Minute))

	all, err := service.Images(ctx, imagebackend.ListOptions{Identity: true})
	assert.NilError(t, err)
	assert.Check(t, is.Len(all, 1))
	assert.Check(t, is.Len(all[0].Manifests, 1))
	if assert.Check(t, all[0].Manifests[0].ImageData != nil) && assert.Check(t, all[0].Manifests[0].ImageData.Identity != nil) {
		assert.Check(t, is.Len(all[0].Manifests[0].ImageData.Identity.Signature, 1))
		assert.Check(t, is.Equal(all[0].Manifests[0].ImageData.Identity.Signature[0].Name, "cached"))
	}
}

func TestImageList(t *testing.T) {
	ctx := namespaces.WithNamespace(t.Context(), "testing")

	blobsDir := t.TempDir()

	toContainerdImage := func(t *testing.T, imageFunc specialimage.SpecialImageFunc) c8dimages.Image {
		idx, err := imageFunc(blobsDir)
		assert.NilError(t, err)

		return imagesFromIndex(idx)[0]
	}

	multilayer := toContainerdImage(t, specialimage.MultiLayer)
	twoplatform := toContainerdImage(t, specialimage.TwoPlatform)
	emptyIndex := toContainerdImage(t, specialimage.EmptyIndex)
	configTarget := toContainerdImage(t, specialimage.ConfigTarget)
	textplain := toContainerdImage(t, specialimage.TextPlain)
	missingMultiPlatform := toContainerdImage(t, func(dir string) (*ocispec.Index, error) {
		idx, _, err := specialimage.PartialMultiPlatform(dir, "missingmp:latest", specialimage.PartialOpts{
			Stored: nil,
			Missing: []ocispec.Platform{
				{OS: "linux", Architecture: "arm64"},
				{OS: "linux", Architecture: "amd64"},
			},
		})
		return idx, err
	})

	cs := &blobsDirContentStore{blobs: filepath.Join(blobsDir, "blobs/sha256")}

	for _, tc := range []struct {
		name   string
		images []c8dimages.Image

		check func(*testing.T, []imagetypes.Summary)
	}{
		{
			name:   "one multi-layer image",
			images: []c8dimages.Image{multilayer},
			check: func(t *testing.T, all []imagetypes.Summary) {
				assert.Check(t, is.Len(all, 1))

				if assert.Check(t, all[0].Descriptor != nil) {
					assert.Check(t, is.DeepEqual(*all[0].Descriptor, multilayer.Target))
				}
				assert.Check(t, is.Equal(all[0].ID, multilayer.Target.Digest.String()))
				assert.Check(t, is.DeepEqual(all[0].RepoTags, []string{"multilayer:latest"}))

				assert.Check(t, is.Len(all[0].Manifests, 1))
				assert.Check(t, all[0].Manifests[0].Available)
				assert.Check(t, is.Equal(all[0].Manifests[0].Kind, imagetypes.ManifestKindImage))
			},
		},
		{
			name:   "one image with two platforms is still one entry",
			images: []c8dimages.Image{twoplatform},
			check: func(t *testing.T, all []imagetypes.Summary) {
				assert.Check(t, is.Len(all, 1))

				if assert.Check(t, all[0].Descriptor != nil) {
					assert.Check(t, is.DeepEqual(*all[0].Descriptor, twoplatform.Target))
				}
				assert.Check(t, is.Equal(all[0].ID, twoplatform.Target.Digest.String()))

				assert.Check(t, is.DeepEqual(all[0].RepoTags, []string{"twoplatform:latest"}))

				i := all[0]
				assert.Check(t, is.Len(i.Manifests, 2))

				assert.Check(t, is.Equal(i.Manifests[0].Kind, imagetypes.ManifestKindImage))
				if assert.Check(t, i.Manifests[0].ImageData != nil) {
					assert.Check(t, is.Equal(i.Manifests[0].ImageData.Platform.Architecture, "amd64"))
				}
				assert.Check(t, is.Equal(i.Manifests[1].Kind, imagetypes.ManifestKindImage))
				if assert.Check(t, i.Manifests[1].ImageData != nil) {
					assert.Check(t, is.Equal(i.Manifests[1].ImageData.Platform.Architecture, "arm64"))
				}
			},
		},
		{
			name:   "two images are two entries",
			images: []c8dimages.Image{multilayer, twoplatform},
			check: func(t *testing.T, all []imagetypes.Summary) {
				assert.Check(t, is.Len(all, 2))

				if assert.Check(t, all[0].Descriptor != nil) {
					assert.Check(t, is.DeepEqual(*all[0].Descriptor, multilayer.Target))
				}
				assert.Check(t, is.Equal(all[0].ID, multilayer.Target.Digest.String()))

				assert.Check(t, is.DeepEqual(all[0].RepoTags, []string{"multilayer:latest"}))

				if assert.Check(t, all[1].Descriptor != nil) {
					assert.Check(t, is.DeepEqual(*all[1].Descriptor, twoplatform.Target))
				}
				assert.Check(t, is.Equal(all[1].ID, twoplatform.Target.Digest.String()))

				assert.Check(t, is.DeepEqual(all[1].RepoTags, []string{"twoplatform:latest"}))

				assert.Check(t, is.Len(all[0].Manifests, 1))
				assert.Check(t, is.Len(all[1].Manifests, 2))

				assert.Check(t, is.Equal(all[0].Manifests[0].Kind, imagetypes.ManifestKindImage))

				assert.Check(t, is.Equal(all[1].Manifests[0].Kind, imagetypes.ManifestKindImage))
				assert.Check(t, is.Equal(all[1].Manifests[1].Kind, imagetypes.ManifestKindImage))
			},
		},
		{
			name:   "three images, one is an empty index",
			images: []c8dimages.Image{multilayer, emptyIndex, twoplatform},
			check: func(t *testing.T, all []imagetypes.Summary) {
				assert.Check(t, is.Len(all, 3))
			},
		},
		{
			name:   "one good image, second has config as a target",
			images: []c8dimages.Image{multilayer, configTarget},
			check: func(t *testing.T, all []imagetypes.Summary) {
				assert.Check(t, is.Len(all, 2))

				sort.Slice(all, func(i, j int) bool {
					return slices.Contains(all[i].RepoTags, "multilayer:latest")
				})

				if assert.Check(t, all[0].Descriptor != nil) {
					assert.Check(t, is.DeepEqual(*all[0].Descriptor, multilayer.Target))
				}
				assert.Check(t, is.Equal(all[0].ID, multilayer.Target.Digest.String()))

				assert.Check(t, is.Len(all[0].Manifests, 1))

				if assert.Check(t, all[1].Descriptor != nil) {
					assert.Check(t, is.DeepEqual(*all[1].Descriptor, configTarget.Target))
				}
				assert.Check(t, is.Len(all[1].Manifests, 0))
			},
		},
		{
			name:   "a non-container image manifest",
			images: []c8dimages.Image{textplain},
			check: func(t *testing.T, all []imagetypes.Summary) {
				assert.Check(t, is.Len(all, 1))

				if assert.Check(t, all[0].Descriptor != nil) {
					assert.Check(t, is.DeepEqual(*all[0].Descriptor, textplain.Target))
				}
				assert.Check(t, is.Equal(all[0].ID, textplain.Target.Digest.String()))

				assert.Assert(t, is.Len(all[0].Manifests, 1))
			},
		},
		{
			name:   "multi-platform with no platforms available locally",
			images: []c8dimages.Image{missingMultiPlatform},
			check: func(t *testing.T, all []imagetypes.Summary) {
				assert.Assert(t, is.Len(all, 1))
				assert.Check(t, is.Len(all[0].Manifests, 2))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := logtest.WithT(ctx, t)
			service := fakeImageService(t, ctx, cs)

			for _, img := range tc.images {
				_, err := service.images.Create(ctx, img)
				assert.NilError(t, err)
			}

			opts := imagebackend.ListOptions{
				Manifests:  true,
				SharedSize: true,
			}
			all, err := service.Images(ctx, opts)
			assert.NilError(t, err)

			sort.Slice(all, func(i, j int) bool {
				firstTag := func(idx int) string {
					if len(all[idx].RepoTags) > 0 {
						return all[idx].RepoTags[0]
					}
					return ""
				}
				return firstTag(i) < firstTag(j)
			})

			tc.check(t, all)
		})
	}
}

func TestComputeSharedSizeIncludesSharedContentBlobs(t *testing.T) {
	sharedChainID := digest.FromString("shared-chain")
	uniqueChainID := digest.FromString("unique-chain")

	sharedBlob := ocispec.Descriptor{
		Digest: digest.FromString("shared-blob"),
		Size:   20,
	}
	uniqueBlob := ocispec.Descriptor{
		Digest: digest.FromString("unique-blob"),
		Size:   30,
	}

	sizeFn := func(d digest.Digest) (int64, error) {
		switch d {
		case sharedChainID:
			return 100, nil
		case uniqueChainID:
			return 200, nil
		default:
			t.Fatalf("unexpected chainID: %s", d)
			return 0, nil
		}
	}

	sharedSize, err := computeSharedSize(
		sharedSizeData{
			chainIDs: []digest.Digest{sharedChainID, uniqueChainID},
			content: []ocispec.Descriptor{
				sharedBlob,
				sharedBlob, // duplicate reference within the same image should not double count.
				uniqueBlob,
			},
		},
		map[digest.Digest]int{
			sharedChainID: 2,
			uniqueChainID: 1,
		},
		map[digest.Digest]int{
			sharedBlob.Digest: 2,
			uniqueBlob.Digest: 1,
		},
		sizeFn,
	)

	assert.NilError(t, err)
	assert.Check(t, is.Equal(sharedSize, int64(120)))
}

type countingContentStore struct {
	content.Store

	mu       sync.Mutex
	readerAt map[digest.Digest]int
	info     map[digest.Digest]int
}

func newCountingContentStore(base content.Store) *countingContentStore {
	return &countingContentStore{
		Store:    base,
		readerAt: make(map[digest.Digest]int),
		info:     make(map[digest.Digest]int),
	}
}

func (s *countingContentStore) ReaderAt(ctx context.Context, desc ocispec.Descriptor) (content.ReaderAt, error) {
	s.mu.Lock()
	s.readerAt[desc.Digest]++
	s.mu.Unlock()
	return s.Store.ReaderAt(ctx, desc)
}

func (s *countingContentStore) Info(ctx context.Context, dgst digest.Digest) (content.Info, error) {
	s.mu.Lock()
	s.info[dgst]++
	s.mu.Unlock()
	return s.Store.Info(ctx, dgst)
}

func (s *countingContentStore) resetCounts() {
	s.mu.Lock()
	clear(s.readerAt)
	clear(s.info)
	s.mu.Unlock()
}

type countingSnapshotter struct {
	snapshots.Snapshotter

	mu         sync.Mutex
	entries    map[string]snapshotTestEntry
	usageCalls map[string]int
	statCalls  map[string]int
}

type snapshotTestEntry struct {
	usage  snapshots.Usage
	parent string
}

func newCountingSnapshotter(entries map[string]snapshotTestEntry) *countingSnapshotter {
	return &countingSnapshotter{
		entries:    entries,
		usageCalls: make(map[string]int),
		statCalls:  make(map[string]int),
	}
}

func (s *countingSnapshotter) Usage(_ context.Context, key string) (snapshots.Usage, error) {
	s.mu.Lock()
	s.usageCalls[key]++
	entry, ok := s.entries[key]
	s.mu.Unlock()
	if !ok {
		return snapshots.Usage{}, cerrdefs.ErrNotFound
	}
	return entry.usage, nil
}

func (s *countingSnapshotter) Stat(_ context.Context, key string) (snapshots.Info, error) {
	s.mu.Lock()
	s.statCalls[key]++
	entry, ok := s.entries[key]
	s.mu.Unlock()
	if !ok {
		return snapshots.Info{}, cerrdefs.ErrNotFound
	}
	return snapshots.Info{Name: key, Parent: entry.parent}, nil
}

type countingContainerStore struct {
	container.Store
	listCalls atomic.Int64
}

func (s *countingContainerStore) List() []*container.Container {
	s.listCalls.Add(1)
	return s.Store.List()
}

func writeImageListTestBlob(t *testing.T, blobsDir string, mediaType string, data []byte) ocispec.Descriptor {
	t.Helper()
	dgst := digest.FromBytes(data)
	assert.NilError(t, os.MkdirAll(blobsDir, 0o755))
	assert.NilError(t, os.WriteFile(filepath.Join(blobsDir, dgst.Encoded()), data, 0o644))
	return ocispec.Descriptor{
		MediaType: mediaType,
		Digest:    dgst,
		Size:      int64(len(data)),
	}
}

func createTestImageInStore(t *testing.T, ctx context.Context, service *ImageService, blobsDir, name string, created time.Time, labels map[string]string, layerPayloads ...[]byte) (c8dimages.Image, ocispec.Descriptor, ocispec.Manifest, []digest.Digest) {
	t.Helper()

	layers := make([]ocispec.Descriptor, 0, len(layerPayloads))
	diffIDs := make([]digest.Digest, 0, len(layerPayloads))
	for _, payload := range layerPayloads {
		desc := writeImageListTestBlob(t, blobsDir, ocispec.MediaTypeImageLayer, payload)
		layers = append(layers, desc)
		diffIDs = append(diffIDs, desc.Digest)
	}

	cfgBytes, err := json.Marshal(ocispec.Image{
		Created:  &created,
		Platform: platforms.DefaultSpec(),
		Config: ocispec.ImageConfig{
			Labels: labels,
		},
		RootFS: ocispec.RootFS{
			Type:    "layers",
			DiffIDs: diffIDs,
		},
	})
	assert.NilError(t, err)
	cfgDesc := writeImageListTestBlob(t, blobsDir, ocispec.MediaTypeImageConfig, cfgBytes)

	mfst := ocispec.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: ocispec.MediaTypeImageManifest,
		Config:    cfgDesc,
		Layers:    layers,
	}
	mfstBytes, err := json.Marshal(mfst)
	assert.NilError(t, err)
	mfstDesc := writeImageListTestBlob(t, blobsDir, ocispec.MediaTypeImageManifest, mfstBytes)

	img, err := service.images.Create(ctx, c8dimages.Image{
		Name:   name,
		Target: mfstDesc,
	})
	assert.NilError(t, err)

	chainIDs := identity.ChainIDs(slices.Clone(diffIDs))
	return img, mfstDesc, mfst, chainIDs
}

func TestImageListDeduplicatesStoreAndContainerCalls(t *testing.T) {
	ctx := namespaces.WithNamespace(t.Context(), "testing-"+t.Name())
	blobsDir := filepath.Join(t.TempDir(), "blobs/sha256")

	cs := newCountingContentStore(&blobsDirContentStore{blobs: blobsDir})
	service := fakeImageService(t, ctx, cs)

	ctrStore := &countingContainerStore{Store: container.NewMemoryStore()}
	service.containers = ctrStore

	baseLayer := []byte("shared-base-layer")
	topLayer1 := []byte("top-layer-image-1")
	topLayer2 := []byte("top-layer-image-2")

	created1 := time.Unix(1700000100, 0).UTC()
	created2 := time.Unix(1700000200, 0).UTC()

	_, mfstDesc1, mfst1, chains1 := createTestImageInStore(t, ctx, service, blobsDir, "docker.io/library/app1:latest", created1, map[string]string{"app": "one"}, baseLayer, topLayer1)
	_, mfstDesc2, mfst2, chains2 := createTestImageInStore(t, ctx, service, blobsDir, "docker.io/library/app2:latest", created2, nil, baseLayer, topLayer2)

	// TwoPlatform exercises OCI index walking (manifest must not be re-read by walkReachableImageManifests).
	twoPlatIdx, twoPlatDescs, err := specialimage.MultiPlatform(filepath.Dir(filepath.Dir(blobsDir)), "docker.io/library/multi:latest", []ocispec.Platform{
		{OS: "linux", Architecture: "amd64"},
		{OS: "linux", Architecture: "arm64"},
	})
	assert.NilError(t, err)
	_, err = service.images.Create(ctx, imagesFromIndex(twoPlatIdx)[0])
	assert.NilError(t, err)

	// Configure snapshotter with shared base chainID between app1 and app2.
	assert.Assert(t, is.Equal(chains1[0], chains2[0]))
	snap := newCountingSnapshotter(map[string]snapshotTestEntry{
		chains1[0].String(): {usage: snapshots.Usage{Size: 1000}},
		chains1[1].String(): {usage: snapshots.Usage{Size: 300}, parent: chains1[0].String()},
		chains2[1].String(): {usage: snapshots.Usage{Size: 500}, parent: chains2[0].String()},
	})
	service.snapshotterServices[service.snapshotter] = snap

	// Attach containers to app1 and one platform of multi, plus one container with nil ImageManifest.
	c1Target := mfstDesc1
	c2Target := mfstDesc1
	multiTarget := twoPlatDescs[0]
	ctrStore.Add("ctr-1", &container.Container{ID: "ctr-1", Created: created1, ImageManifest: &c1Target})
	ctrStore.Add("ctr-2", &container.Container{ID: "ctr-2", Created: created2, ImageManifest: &c2Target})
	ctrStore.Add("ctr-multi", &container.Container{ID: "ctr-multi", Created: created2, ImageManifest: &multiTarget})
	ctrStore.Add("ctr-nil", &container.Container{ID: "ctr-nil", Created: created1})

	cs.resetCounts()
	summaries, err := service.Images(ctx, imagebackend.ListOptions{
		Manifests:  true,
		SharedSize: true,
	})
	assert.NilError(t, err)
	assert.Assert(t, is.Len(summaries, 3))

	// Containers must be listed once per Images() call, not once per manifest.
	assert.Check(t, is.Equal(ctrStore.listCalls.Load(), int64(1)))

	// Each manifest and config must be read at most once; layers Info-checked at most once.
	assert.Check(t, is.Equal(cs.readerAt[mfstDesc1.Digest], 1))
	assert.Check(t, is.Equal(cs.readerAt[mfstDesc2.Digest], 1))
	assert.Check(t, is.Equal(cs.readerAt[mfst1.Config.Digest], 1))
	assert.Check(t, is.Equal(cs.readerAt[mfst2.Config.Digest], 1))
	assert.Check(t, is.Equal(cs.readerAt[twoPlatDescs[0].Digest], 1))
	assert.Check(t, is.Equal(cs.readerAt[twoPlatDescs[1].Digest], 1))
	assert.Check(t, is.Equal(cs.info[mfst1.Layers[1].Digest], 1))
	assert.Check(t, is.Equal(cs.info[mfst2.Layers[1].Digest], 1))

	// Shared base snapshot must be queried only once across both images and SharedSize.
	assert.Check(t, is.Equal(snap.usageCalls[chains1[0].String()], 1))
	assert.Check(t, is.Equal(snap.statCalls[chains1[0].String()], 1))
	assert.Check(t, is.Equal(snap.usageCalls[chains1[1].String()], 1))
	assert.Check(t, is.Equal(snap.usageCalls[chains2[1].String()], 1))

	byID := make(map[string]imagetypes.Summary, len(summaries))
	for _, s := range summaries {
		byID[s.ID] = s
	}

	app1 := byID[mfstDesc1.Digest.String()]
	expectedContent1 := mfstDesc1.Size + mfst1.Config.Size + mfst1.Layers[0].Size + mfst1.Layers[1].Size
	assert.Check(t, is.Equal(app1.Created, created1.Unix()))
	assert.Check(t, is.DeepEqual(app1.Labels, map[string]string{"app": "one"}))
	assert.Check(t, is.Equal(app1.Size, expectedContent1+1300))
	assert.Check(t, is.Equal(app1.SharedSize, int64(1000)+mfst1.Layers[0].Size))
	assert.Check(t, is.Equal(app1.Containers, int64(2)))
	assert.Check(t, is.DeepEqual(app1.Manifests[0].ImageData.Containers, []string{"ctr-2", "ctr-1"}))

	app2 := byID[mfstDesc2.Digest.String()]
	expectedContent2 := mfstDesc2.Size + mfst2.Config.Size + mfst2.Layers[0].Size + mfst2.Layers[1].Size
	assert.Check(t, is.Equal(app2.Created, created2.Unix()))
	assert.Check(t, is.DeepEqual(app2.Labels, map[string]string{}))
	assert.Check(t, is.Equal(app2.Size, expectedContent2+1500))
	assert.Check(t, is.Equal(app2.SharedSize, int64(1000)+mfst2.Layers[0].Size))
	assert.Check(t, is.Equal(app2.Containers, int64(0)))
}

func TestImageListEdgeCases(t *testing.T) {
	ctx := namespaces.WithNamespace(t.Context(), "testing-"+t.Name())

	t.Run("missing ancestor snapshot reports zero unpacked size", func(t *testing.T) {
		blobsDir := filepath.Join(t.TempDir(), "blobs/sha256")
		cs := &blobsDirContentStore{blobs: blobsDir}
		service := fakeImageService(t, ctx, cs)

		_, mfstDesc, mfst, chains := createTestImageInStore(t, ctx, service, blobsDir, "docker.io/library/broken-snap:latest", time.Now().UTC(), nil, []byte("base"), []byte("top"))

		// Top snapshot exists, but its parent is missing.
		service.snapshotterServices[service.snapshotter] = newCountingSnapshotter(map[string]snapshotTestEntry{
			chains[1].String(): {usage: snapshots.Usage{Size: 500}, parent: chains[0].String()},
		})

		all, err := service.Images(ctx, imagebackend.ListOptions{Manifests: true, SharedSize: true})
		assert.NilError(t, err)
		assert.Assert(t, is.Len(all, 1))

		expectedContent := mfstDesc.Size + mfst.Config.Size + mfst.Layers[0].Size + mfst.Layers[1].Size
		assert.Check(t, is.Equal(all[0].Size, expectedContent))
		assert.Check(t, is.Equal(all[0].Manifests[0].ImageData.Size.Unpacked, int64(0)))
	})

	t.Run("scratch image with no layers", func(t *testing.T) {
		blobsDir := filepath.Join(t.TempDir(), "blobs/sha256")
		cs := &blobsDirContentStore{blobs: blobsDir}
		service := fakeImageService(t, ctx, cs)

		_, mfstDesc, mfst, _ := createTestImageInStore(t, ctx, service, blobsDir, "docker.io/library/scratch:latest", time.Now().UTC(), map[string]string{"k": "v"})

		all, err := service.Images(ctx, imagebackend.ListOptions{Manifests: true, SharedSize: true})
		assert.NilError(t, err)
		assert.Assert(t, is.Len(all, 1))
		assert.Check(t, is.Equal(all[0].Size, mfstDesc.Size+mfst.Config.Size))
		assert.Check(t, is.DeepEqual(all[0].Labels, map[string]string{"k": "v"}))
		assert.Check(t, all[0].Manifests[0].Available)
	})

	t.Run("missing config blob keeps layer content size and marks unavailable", func(t *testing.T) {
		blobsDir := filepath.Join(t.TempDir(), "blobs/sha256")
		cs := &blobsDirContentStore{blobs: blobsDir}
		service := fakeImageService(t, ctx, cs)

		_, mfstDesc, mfst, _ := createTestImageInStore(t, ctx, service, blobsDir, "docker.io/library/missing-cfg:latest", time.Now().UTC(), nil, []byte("layer-data"))
		assert.NilError(t, cs.Delete(ctx, mfst.Config.Digest))

		all, err := service.Images(ctx, imagebackend.ListOptions{Manifests: true, SharedSize: true})
		assert.NilError(t, err)
		assert.Assert(t, is.Len(all, 1))
		assert.Check(t, !all[0].Manifests[0].Available)
		assert.Check(t, is.Equal(all[0].Size, mfstDesc.Size+mfst.Layers[0].Size))
		assert.Check(t, is.Equal(all[0].Manifests[0].Size.Content, mfstDesc.Size+mfst.Layers[0].Size))
	})
}
