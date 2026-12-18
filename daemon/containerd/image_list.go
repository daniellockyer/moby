package containerd

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/containerd/containerd/v2/core/content"
	c8dimages "github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/snapshots"
	"github.com/containerd/containerd/v2/pkg/labels"
	cerrdefs "github.com/containerd/errdefs"
	"github.com/containerd/log"
	"github.com/containerd/platforms"
	"github.com/distribution/reference"
	"github.com/moby/buildkit/util/attestation"
	dockerspec "github.com/moby/docker-image-spec/specs-go/v1"
	imagetypes "github.com/moby/moby/api/types/image"
	"github.com/moby/moby/v2/daemon/internal/filters"
	"github.com/moby/moby/v2/daemon/internal/timestamp"
	"github.com/moby/moby/v2/daemon/server/imagebackend"
	"github.com/moby/moby/v2/errdefs"
	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/identity"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/pkg/errors"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
)

// Subset of ocispec.Image that only contains Labels
type configLabels struct {
	// Created is the combined date and time at which the image was created, formatted as defined by RFC 3339, section 5.6.
	Created *time.Time `json:"created,omitempty"`

	Config struct {
		Labels map[string]string `json:"Labels,omitempty"`
	} `json:"config"`
}

var acceptedImageFilterTags = map[string]bool{
	"dangling":  true,
	"label":     true,
	"label!":    true,
	"before":    true,
	"since":     true,
	"reference": true,
	"until":     true,
}

// byCreated is a temporary type used to sort a list of images by creation
// time.
type byCreated []imagetypes.Summary

func (r byCreated) Len() int           { return len(r) }
func (r byCreated) Swap(i, j int)      { r[i], r[j] = r[j], r[i] }
func (r byCreated) Less(i, j int) bool { return r[i].Created < r[j].Created }

// sharedSizeData groups chainIDs and content descriptors for a single image.
type sharedSizeData struct {
	chainIDs []digest.Digest
	content  []ocispec.Descriptor
}

// Images returns a filtered list of images.
//
// TODO(thaJeztah): verify behavior of `RepoDigests` and `RepoTags` for images without (untagged) or multiple tags; see https://github.com/moby/moby/issues/43861
// TODO(thaJeztah): verify "Size" vs "VirtualSize" in images; see https://github.com/moby/moby/issues/43862
func (i *ImageService) Images(ctx context.Context, opts imagebackend.ListOptions) ([]imagetypes.Summary, error) {
	if err := opts.Filters.Validate(acceptedImageFilterTags); err != nil {
		return nil, err
	}

	filter, err := i.setupFilters(ctx, opts.Filters)
	if err != nil {
		return nil, err
	}

	imgs, err := i.images.List(ctx)
	if err != nil {
		return nil, err
	}

	uniqueImages := map[digest.Digest]c8dimages.Image{}
	tagsByDigest := map[digest.Digest][]string{}
	intermediateImages := map[digest.Digest]struct{}{}

	hideIntermediate := !opts.All
	if hideIntermediate {
		for _, img := range imgs {
			parent, ok := img.Labels[imageLabelClassicBuilderParent]
			if ok && parent != "" {
				dgst, err := digest.Parse(parent)
				if err != nil {
					log.G(ctx).WithFields(log.Fields{
						"error": err,
						"value": parent,
					}).Warnf("invalid %s label value", imageLabelClassicBuilderParent)
				}
				intermediateImages[dgst] = struct{}{}
			}
		}
	}

	// TODO: Allow platform override?
	platformMatcher := matchAnyWithPreference(i.hostPlatformMatcher(), nil)

	for _, img := range imgs {
		isDangling := isDanglingImage(img)

		if hideIntermediate && isDangling {
			if _, ok := intermediateImages[img.Target.Digest]; ok {
				continue
			}
		}

		if !filter(img) {
			continue
		}

		dgst := img.Target.Digest
		if isDangling {
			if _, ok := uniqueImages[dgst]; !ok {
				uniqueImages[dgst] = img
			}
			continue
		}
		uniqueImages[dgst] = img

		ref, err := reference.ParseNormalizedNamed(img.Name)
		if err != nil {
			continue
		}
		tagsByDigest[dgst] = append(tagsByDigest[dgst], reference.FamiliarString(ref))
	}

	resultsMut := sync.Mutex{}
	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(runtime.NumCPU() * 2)

	// TODO(thaJeztah): do we need to take multiple snapshotters into account? See https://github.com/moby/moby/issues/45273
	snapshotter := i.snapshotterService(i.snapshotter)
	state := &imageListState{
		containersByManifest: i.containersByManifest(),
		snapshotUsage:        newSnapshotUsageCache(snapshotter),
	}

	var (
		summaries  = make([]imagetypes.Summary, 0, len(uniqueImages))
		sharedData []sharedSizeData
		layers     map[digest.Digest]int
		blobs      map[digest.Digest]int
	)
	if opts.SharedSize {
		sharedData = make([]sharedSizeData, 0, len(uniqueImages))
		layers = make(map[digest.Digest]int)
		blobs = make(map[digest.Digest]int)
	}

	for _, img := range uniqueImages {
		eg.Go(func() error {
			image, multiSummary, err := i.imageSummary(egCtx, img, platformMatcher, opts, tagsByDigest, state)
			if err != nil {
				return err
			}
			// No error, but image should be skipped.
			if image == nil {
				return nil
			}

			if !opts.Manifests && !opts.Identity {
				image.Manifests = nil
			}
			resultsMut.Lock()
			summaries = append(summaries, *image)

			if opts.SharedSize {
				sharedData = append(sharedData, sharedSizeData{
					chainIDs: multiSummary.AllChainIDs,
					content:  multiSummary.content,
				})
				for _, id := range multiSummary.AllChainIDs {
					layers[id] = layers[id] + 1
				}

				seen := map[digest.Digest]struct{}{}
				for _, desc := range multiSummary.content {
					if _, ok := seen[desc.Digest]; ok {
						continue
					}
					seen[desc.Digest] = struct{}{}
					blobs[desc.Digest]++
				}
			}
			resultsMut.Unlock()
			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return nil, err
	}

	if opts.SharedSize {
		sizeCache := make(map[digest.Digest]int64)
		for n, data := range sharedData {
			sharedSize, err := computeSharedSize(data, layers, blobs, func(d digest.Digest) (int64, error) {
				if s, ok := state.snapshotUsage.cachedSize(d); ok {
					return s, nil
				}
				if s, ok := sizeCache[d]; ok {
					return s, nil
				}
				usage, err := snapshotter.Usage(ctx, d.String())
				if err != nil {
					if cerrdefs.IsNotFound(err) {
						sizeCache[d] = 0
						return 0, nil
					}
					return 0, err
				}
				sizeCache[d] = usage.Size
				return usage.Size, nil
			})
			if err != nil {
				return nil, err
			}
			summaries[n].SharedSize = sharedSize
		}
	}

	sort.Sort(sort.Reverse(byCreated(summaries)))

	return summaries, nil
}

type imageListState struct {
	containersByManifest map[digest.Digest][]string
	snapshotUsage        *snapshotUsageCache
}

type snapshotNode struct {
	usage    snapshots.Usage
	parent   string
	notFound bool
}

// snapshotUsageCache deduplicates snapshotter Usage/Stat RPCs across images
// sharing base layers within a single Images() call.
type snapshotUsageCache struct {
	snapshotter snapshots.Snapshotter

	mu    sync.Mutex
	nodes map[string]snapshotNode
	sf    singleflight.Group
}

func newSnapshotUsageCache(snapshotter snapshots.Snapshotter) *snapshotUsageCache {
	return &snapshotUsageCache{
		snapshotter: snapshotter,
		nodes:       make(map[string]snapshotNode),
	}
}

func (c *snapshotUsageCache) node(ctx context.Context, key string) (snapshotNode, error) {
	c.mu.Lock()
	if n, ok := c.nodes[key]; ok {
		c.mu.Unlock()
		return n, nil
	}
	c.mu.Unlock()

	v, err, _ := c.sf.Do(key, func() (any, error) {
		c.mu.Lock()
		if n, ok := c.nodes[key]; ok {
			c.mu.Unlock()
			return n, nil
		}
		c.mu.Unlock()

		usage, err := c.snapshotter.Usage(ctx, key)
		if err != nil {
			if cerrdefs.IsNotFound(err) {
				n := snapshotNode{notFound: true}
				c.mu.Lock()
				c.nodes[key] = n
				c.mu.Unlock()
				return n, nil
			}
			return snapshotNode{}, errdefs.System(errors.Wrapf(err, "snapshotter.Usage failed for %s", key))
		}

		info, err := c.snapshotter.Stat(ctx, key)
		if err != nil {
			return snapshotNode{}, errdefs.System(errors.Wrapf(err, "snapshotter.Stat failed for %s", key))
		}

		n := snapshotNode{
			usage:  usage,
			parent: info.Parent,
		}
		c.mu.Lock()
		c.nodes[key] = n
		c.mu.Unlock()
		return n, nil
	})
	if err != nil {
		return snapshotNode{}, err
	}
	return v.(snapshotNode), nil
}

func (c *snapshotUsageCache) totalUsage(ctx context.Context, snapshotID string) (snapshots.Usage, error) {
	var total snapshots.Usage
	next := snapshotID

	for next != "" {
		n, err := c.node(ctx, next)
		if err != nil {
			return total, err
		}
		if n.notFound {
			return total, errdefs.NotFound(fmt.Errorf("non-existing ancestor of %s: %s", snapshotID, next))
		}
		total.Size += n.usage.Size
		total.Inodes += n.usage.Inodes
		next = n.parent
	}
	return total, nil
}

// cachedSize returns the cached single-snapshot size if key was already visited
// during totalUsage. Must be called after concurrent totalUsage calls complete.
func (c *snapshotUsageCache) cachedSize(d digest.Digest) (int64, bool) {
	n, ok := c.nodes[d.String()]
	if !ok {
		return 0, false
	}
	if n.notFound {
		return 0, true
	}
	return n.usage.Size, true
}

func (i *ImageService) containersByManifest() map[digest.Digest][]string {
	ctrs := i.containers.List()
	if len(ctrs) == 0 {
		return nil
	}
	byManifest := make(map[digest.Digest][]string, len(ctrs))
	for _, c := range ctrs {
		if c.ImageManifest != nil {
			byManifest[c.ImageManifest.Digest] = append(byManifest[c.ImageManifest.Digest], c.ID)
		}
	}
	return byManifest
}

type multiPlatformSummary struct {
	// Image is the containerd image object.
	Image c8dimages.Image

	// Manifests contains the summaries of manifests present in this image.
	Manifests []imagetypes.ManifestSummary

	// AllChainIDs contains the chainIDs of all the layers of the image (including all its platforms).
	AllChainIDs []digest.Digest

	// TotalSize is the total size of the image including all its platform.
	TotalSize int64

	// ContainersCount is the count of containers using the image.
	ContainersCount int64

	// Best is the single platform image manifest preferred by the platform matcher.
	Best *ImageManifest

	// BestManifest is the summary of the best image.
	BestManifest imagetypes.ManifestSummary

	// BestPlatform is the platform of the best image.
	BestPlatform ocispec.Platform

	// BestCreated and BestLabels retain the decoded config metadata of Best so
	// callers don't need to re-read and unmarshal the image config.
	BestCreated *time.Time
	BestLabels  map[string]string

	manifestIdentityRefs map[digest.Digest]manifestIdentityRef

	content []ocispec.Descriptor
}

type manifestIdentityRef struct {
	manifest *ImageManifest
	platform ocispec.Platform
}

func (i *ImageService) inspectPresentDescriptors(ctx context.Context, descs []ocispec.Descriptor, out *[]ocispec.Descriptor) (allPresent bool, totalSize int64, _ error) {
	allPresent = true
	for _, desc := range descs {
		if c8dimages.IsManifestType(desc.MediaType) || c8dimages.IsIndexType(desc.MediaType) {
			var found bool
			err := i.walkPresentChildren(ctx, desc, func(_ context.Context, d ocispec.Descriptor) error {
				found = true
				totalSize += d.Size
				*out = append(*out, d)
				return nil
			})
			if err != nil {
				return false, 0, err
			}
			if !found {
				allPresent = false
			}
			continue
		}

		if _, err := i.content.Info(ctx, desc.Digest); err != nil {
			if cerrdefs.IsNotFound(err) {
				allPresent = false
				continue
			}
			return false, 0, err
		}
		totalSize += desc.Size
		*out = append(*out, desc)
	}
	return allPresent, totalSize, nil
}

func (i *ImageService) multiPlatformSummary(ctx context.Context, img c8dimages.Image, platformMatcher platforms.MatchComparer) (*multiPlatformSummary, error) {
	return i.multiPlatformSummaryWithState(ctx, img, platformMatcher, nil)
}

func (i *ImageService) multiPlatformSummaryWithState(ctx context.Context, img c8dimages.Image, platformMatcher platforms.MatchComparer, state *imageListState) (*multiPlatformSummary, error) {
	var containersByManifest map[digest.Digest][]string
	if state != nil {
		containersByManifest = state.containersByManifest
	} else {
		containersByManifest = i.containersByManifest()
	}

	var summary multiPlatformSummary
	err := i.walkReachableImageManifests(ctx, img, func(img *ImageManifest) error {
		target := img.Target()

		manifestLogger := func() *log.Entry {
			return log.G(ctx).WithFields(log.Fields{
				"image":    img.Name(),
				"digest":   target.Digest,
				"manifest": target,
			})
		}

		mfst, err := img.Manifest(ctx)
		manifestPresent := true
		if err != nil {
			if !cerrdefs.IsNotFound(err) {
				manifestLogger().WithError(err).Warn("checking availability of platform specific manifest failed")
				return nil
			}
			manifestPresent = false
		}

		mfstSummary := imagetypes.ManifestSummary{
			ID:         target.Digest.String(),
			Available:  manifestPresent,
			Descriptor: target,
			Kind:       imagetypes.ManifestKindUnknown,
		}

		defer func() {
			summary.Manifests = append(summary.Manifests, mfstSummary)
		}()

		var contentSize int64
		if manifestPresent {
			contentSize += target.Size
			summary.content = append(summary.content, target)
		}

		isPseudo, err := img.IsPseudoImage(ctx)

		// Ignore not found error as it's expected in case where the image is
		// not fully available. Otherwise, just continue to the next manifest,
		// so we don't error out the whole list in case the error is related to
		// the content itself (e.g. corrupted data) or just manifest kind that
		// we don't know about (yet).
		if err != nil && !cerrdefs.IsNotFound(err) {
			manifestLogger().WithError(err).Debug("pseudo image check failed")
			return nil
		}

		if isPseudo {
			if manifestPresent {
				cfgAvail, cfgSize, cfgErr := i.inspectPresentDescriptors(ctx, []ocispec.Descriptor{mfst.Config}, &summary.content)
				if cfgErr != nil {
					mfstSummary.Available = false
					manifestLogger().WithField("isPseudo", isPseudo).WithError(cfgErr).Warn("failed to calculate content size")
				} else {
					layersAvail, layersSize, layersErr := i.inspectPresentDescriptors(ctx, mfst.Layers, &summary.content)
					if layersErr != nil {
						mfstSummary.Available = false
						manifestLogger().WithField("isPseudo", isPseudo).WithError(layersErr).Warn("failed to calculate content size")
					} else {
						mfstSummary.Available = cfgAvail && layersAvail
						contentSize += cfgSize + layersSize
						mfstSummary.Size.Content = contentSize
						summary.TotalSize += contentSize
						mfstSummary.Size.Total += contentSize
					}
				}
			}
			if img.IsAttestation() {
				if s := target.Annotations[attestation.DockerAnnotationReferenceDigest]; s != "" {
					dgst, err := digest.Parse(s)
					if err != nil {
						manifestLogger().WithField("isPseudo", isPseudo).WithError(err).Warn("failed to parse attestation digest")
						return nil
					}

					mfstSummary.Kind = imagetypes.ManifestKindAttestation
					mfstSummary.AttestationData = &imagetypes.AttestationProperties{For: dgst}
				}
			}

			return nil
		}

		mfstSummary.Kind = imagetypes.ManifestKindImage
		mfstSummary.ImageData = &imagetypes.ImageProperties{}
		if target.Platform != nil {
			mfstSummary.ImageData.Platform = *target.Platform
		}

		if cids := containersByManifest[target.Digest]; len(cids) > 0 {
			mfstSummary.ImageData.Containers = slices.Clone(cids)
			summary.ContainersCount += int64(len(cids))
		}

		if !manifestPresent {
			return nil
		}

		layersAvailable, layersSize, layersErr := i.inspectPresentDescriptors(ctx, mfst.Layers, &summary.content)
		if layersErr != nil {
			manifestLogger().WithField("isPseudo", isPseudo).WithError(layersErr).Warn("failed to calculate content size")
		} else {
			contentSize += layersSize
		}

		var dockerImage dockerspec.DockerOCIImage
		configPresent := false
		configDecoded := false
		configData, cfgErr := content.ReadBlob(ctx, i.content, mfst.Config)
		if cfgErr != nil {
			if !cerrdefs.IsNotFound(cfgErr) {
				manifestLogger().WithField("isPseudo", isPseudo).WithError(errors.Wrap(cfgErr, "failed to read config content")).Warn("failed to read image config")
			}
		} else {
			configPresent = true
			contentSize += mfst.Config.Size
			summary.content = append(summary.content, mfst.Config)
			if unmarshalErr := json.Unmarshal(configData, &dockerImage); unmarshalErr != nil {
				manifestLogger().WithField("isPseudo", isPseudo).WithError(errors.Wrap(unmarshalErr, "could not deserialize image config")).Warn("failed to read image config")
			} else {
				configDecoded = true
			}
		}

		if layersErr == nil {
			mfstSummary.Available = layersAvailable && configPresent
			mfstSummary.Size.Content = contentSize
			summary.TotalSize += contentSize
			mfstSummary.Size.Total += contentSize
		} else {
			mfstSummary.Available = false
		}

		if !configDecoded {
			// Nothing to report for this platform without its config, so it
			// can't be the best match.
			return nil
		}

		if dockerImage.Platform.OS != "" {
			if target.Platform == nil {
				mfstSummary.ImageData.Platform = dockerImage.Platform
			}
		}

		if dockerImage.RootFS.DiffIDs != nil {
			chainIDs := identity.ChainIDs(dockerImage.RootFS.DiffIDs)
			if len(chainIDs) > 0 {
				topChainID := chainIDs[len(chainIDs)-1].String()
				var (
					snapshotUsage snapshots.Usage
					err           error
				)
				if state != nil && state.snapshotUsage != nil {
					snapshotUsage, err = state.snapshotUsage.totalUsage(ctx, topChainID)
				} else {
					snapshotUsage, err = calculateSnapshotTotalUsage(ctx, i.snapshotterService(i.snapshotter), topChainID)
				}
				if err != nil {
					if !cerrdefs.IsNotFound(err) {
						manifestLogger().WithFields(log.Fields{
							"isPseudo": isPseudo,
							"platform": mfstSummary.ImageData.Platform,
							"error":    err,
						}).Warn("failed to determine platform specific unpacked size")
					}
					snapshotUsage = snapshots.Usage{}
				}
				unpackedSize := snapshotUsage.Size

				mfstSummary.ImageData.Size.Unpacked = unpackedSize
				mfstSummary.Size.Total += unpackedSize
				summary.TotalSize += unpackedSize
			}

			summary.AllChainIDs = append(summary.AllChainIDs, chainIDs...)
		}

		platform := mfstSummary.ImageData.Platform
		if mfstSummary.Available {
			if summary.manifestIdentityRefs == nil {
				summary.manifestIdentityRefs = map[digest.Digest]manifestIdentityRef{}
			}
			summary.manifestIdentityRefs[target.Digest] = manifestIdentityRef{
				manifest: img,
				platform: platform,
			}
		}

		// Filter out platforms that don't match the requested platform.  Do it
		// after the size, container count and chainIDs are summed up to have
		// the single combined entry still represent the whole multi-platform
		// image.
		if !platformMatcher.Match(platform) {
			return nil
		}

		if summary.Best == nil || platformMatcher.Less(platform, summary.BestPlatform) {
			summary.Best = img
			summary.BestManifest = mfstSummary
			summary.BestPlatform = platform
			summary.BestCreated = dockerImage.Created
			summary.BestLabels = dockerImage.Config.Labels
		}

		return nil
	})
	if err != nil {
		if errors.Is(err, errNotManifestOrIndex) {
			log.G(ctx).WithFields(log.Fields{
				"error":      err,
				"image":      img.Name,
				"descriptor": img.Target,
			}).Warn("unexpected image target (neither a manifest nor index)")
		} else {
			return nil, err
		}
	}

	return &summary, nil
}

// imageSummary returns a summary of the image, including the total size of the image and all its platforms.
// It also returns the chainIDs of all the layers of the image (including all its platforms).
// All return values will be nil if the image should be skipped.
func (i *ImageService) imageSummary(ctx context.Context, img c8dimages.Image, platformMatcher platforms.MatchComparer,
	opts imagebackend.ListOptions, tagsByDigest map[digest.Digest][]string, state *imageListState,
) (*imagetypes.Summary, *multiPlatformSummary, error) {
	summary, err := i.multiPlatformSummaryWithState(ctx, img, platformMatcher, state)
	if err != nil {
		return nil, nil, err
	}
	if opts.Identity {
		i.populateManifestIdentitiesFromCache(ctx, img.Target, summary)
	}

	best := summary.Best
	if best == nil {
		target := img.Target
		return &imagetypes.Summary{
			ID:          target.Digest.String(),
			RepoDigests: []string{target.Digest.String()},
			RepoTags:    tagsByDigest[target.Digest],
			Size:        summary.TotalSize,
			Manifests:   summary.Manifests,
			// -1 indicates that the value has not been set (avoids ambiguity
			// between 0 (default) and "not set". We cannot use a pointer (nil)
			// for this, as the JSON representation uses "omitempty", which would
			// consider both "0" and "nil" to be "empty".
			SharedSize: -1,
			Containers: -1,
			Descriptor: &target,
		}, summary, nil
	}

	image := i.singlePlatformImage(ctx, tagsByDigest[best.RealTarget.Digest], summary)
	image.Size = summary.TotalSize
	image.Manifests = summary.Manifests
	target := img.Target
	image.Descriptor = &target
	image.Containers = summary.ContainersCount
	return image, summary, nil
}

func (i *ImageService) populateManifestIdentitiesFromCache(ctx context.Context, imageDesc ocispec.Descriptor, summary *multiPlatformSummary) {
	if summary == nil {
		return
	}
	for idx := range summary.Manifests {
		mfst := &summary.Manifests[idx]
		if mfst.Kind != imagetypes.ManifestKindImage || !mfst.Available {
			continue
		}
		if mfst.ImageData == nil {
			continue
		}
		ref, ok := summary.manifestIdentityRefs[mfst.Descriptor.Digest]
		if !ok || ref.manifest == nil {
			continue
		}
		idt, err := i.imageIdentityFromCache(ctx, imageDesc, &multiPlatformSummary{
			Best:         ref.manifest,
			BestPlatform: ref.platform,
		})
		if err != nil {
			logger := log.G(ctx).WithError(err).WithFields(log.Fields{
				"image":    imageDesc.Digest,
				"manifest": mfst.Descriptor.Digest,
				"platform": platforms.FormatAll(ref.platform),
			})
			if cerrdefs.IsNotFound(err) {
				logger.Debug("skipping manifest Identity property: manifest content not found")
				continue
			}
			logger.Warn("failed to determine manifest Identity property")
			continue
		}
		mfst.ImageData.Identity = idt
	}
}

func (i *ImageService) singlePlatformImage(ctx context.Context, repoTags []string, multi *multiPlatformSummary) *imagetypes.Summary {
	var repoDigests []string
	rawImg := multi.Best.Metadata()
	target := rawImg.Target.Digest

	ref, err := reference.ParseNamed(rawImg.Name)
	if err != nil {
		// If the image has unexpected name format (not a Named reference or a dangling image)
		// add the offending name to RepoTags but also log an error to make it clear to the
		// administrator that this is unexpected.
		// TODO: Reconsider when containerd is more strict on image names, see:
		//       https://github.com/containerd/containerd/issues/7986
		if !isDanglingImage(rawImg) {
			log.G(ctx).WithFields(log.Fields{
				"name":   rawImg.Name,
				"digest": target,
			}).WithError(err).Error("failed to parse image name as reference")
			repoTags = append(repoTags, rawImg.Name)
		}
	} else {
		digested, err := reference.WithDigest(reference.TrimNamed(ref), target)
		if err != nil {
			log.G(ctx).WithFields(log.Fields{
				"name":   rawImg.Name,
				"digest": target,
			}).WithError(err).Error("failed to create digested reference")
		} else {
			repoDigests = append(repoDigests, reference.FamiliarString(digested))
		}
	}

	summary := &imagetypes.Summary{
		ParentID:    rawImg.Labels[imageLabelClassicBuilderParent],
		ID:          target.String(),
		RepoDigests: repoDigests,
		RepoTags:    repoTags,
		// -1 indicates that the value has not been set (avoids ambiguity
		// between 0 (default) and "not set". We cannot use a pointer (nil)
		// for this, as the JSON representation uses "omitempty", which would
		// consider both "0" and "nil" to be "empty".
		SharedSize: -1,
		Containers: -1,
	}

	if multi.BestCreated != nil {
		summary.Created = multi.BestCreated.Unix()
	}
	if multi.BestLabels != nil {
		summary.Labels = multi.BestLabels
	} else {
		summary.Labels = map[string]string{}
	}

	return summary
}

type imageFilterFunc func(image c8dimages.Image) bool

// setupFilters constructs an imageFilterFunc from the given imageFilters.
//
// filterFunc is a function that checks whether given image matches the filters.
// TODO(thaJeztah): reimplement filters using containerd filters if possible: see https://github.com/moby/moby/issues/43845
func (i *ImageService) setupFilters(ctx context.Context, imageFilters filters.Args) (filterFunc imageFilterFunc, outErr error) {
	var fltrs []imageFilterFunc
	err := imageFilters.WalkValues("before", func(value string) error {
		img, err := i.GetImage(ctx, value, imagebackend.GetImageOpts{})
		if err != nil {
			return err
		}
		if img != nil && img.Created != nil {
			fltrs = append(fltrs, func(candidate c8dimages.Image) bool {
				cand, err := i.GetImage(ctx, candidate.Name, imagebackend.GetImageOpts{})
				if err != nil {
					return false
				}
				return cand.Created != nil && cand.Created.Before(*img.Created)
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	err = imageFilters.WalkValues("since", func(value string) error {
		img, err := i.GetImage(ctx, value, imagebackend.GetImageOpts{})
		if err != nil {
			return err
		}
		if img != nil && img.Created != nil {
			fltrs = append(fltrs, func(candidate c8dimages.Image) bool {
				cand, err := i.GetImage(ctx, candidate.Name, imagebackend.GetImageOpts{})
				if err != nil {
					return false
				}
				return cand.Created != nil && cand.Created.After(*img.Created)
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	now := time.Now()
	err = imageFilters.WalkValues("until", func(value string) error {
		until, err := timestamp.Parse(value, now)
		if err != nil {
			return errdefs.InvalidParameter(fmt.Errorf("invalid value for 'until' filter: %w", err))
		}

		fltrs = append(fltrs, func(image c8dimages.Image) bool {
			return image.CreatedAt.Before(until)
		})
		return nil
	})
	if err != nil {
		return nil, err
	}

	labelFn, err := setupLabelFilter(ctx, i.content, imageFilters)
	if err != nil {
		return nil, err
	}
	if labelFn != nil {
		fltrs = append(fltrs, labelFn)
	}

	if imageFilters.Contains("dangling") {
		danglingValue, err := imageFilters.GetBoolOrDefault("dangling", false)
		if err != nil {
			return nil, err
		}
		fltrs = append(fltrs, func(image c8dimages.Image) bool {
			return danglingValue == isDanglingImage(image)
		})
	}

	if refs := imageFilters.Get("reference"); len(refs) != 0 {
		fltrs = append(fltrs, func(image c8dimages.Image) bool {
			ref, err := reference.ParseNormalizedNamed(image.Name)
			if err != nil {
				return false
			}
			// Match the filter pattern against both the familiar and
			// canonical forms of the image reference (with and
			// without tag), so that e.g. "alpine" and
			// "docker.io/library/alpine" (and their glob variants)
			// both match.
			targets := []string{
				reference.FamiliarString(ref),
				reference.FamiliarName(ref),
				reference.TagNameOnly(ref).String(),
				ref.Name(),
			}
			for _, value := range refs {
				for _, target := range targets {
					matched, err := path.Match(value, target)
					if err != nil {
						return false
					}
					if matched {
						return true
					}
				}
			}
			return false
		})
	}

	return func(image c8dimages.Image) bool {
		for _, filter := range fltrs {
			if !filter(image) {
				return false
			}
		}
		return true
	}, nil
}

// setupLabelFilter parses filter args for "label" and "label!" and returns a
// filter func which will check if any image config from the given image has
// labels that match given predicates.
func setupLabelFilter(ctx context.Context, store content.Store, fltrs filters.Args) (func(image c8dimages.Image) bool, error) {
	type labelCheck struct {
		key        string
		value      string
		onlyExists bool
		negate     bool
	}

	var checks []labelCheck
	for _, fltrName := range []string{"label", "label!"} {
		for _, l := range fltrs.Get(fltrName) {
			k, v, found := strings.Cut(l, "=")
			err := labels.Validate(k, v)
			if err != nil {
				return nil, err
			}

			negate := strings.HasSuffix(fltrName, "!")

			// If filter value is key!=value then flip the above.
			if before, ok := strings.CutSuffix(k, "!"); ok {
				k = before
				negate = !negate
			}

			checks = append(checks, labelCheck{
				key:        k,
				value:      v,
				onlyExists: !found,
				negate:     negate,
			})
		}
	}

	if len(checks) == 0 {
		return nil, nil
	}

	return func(image c8dimages.Image) bool {
		// This is not an error, but a signal to Dispatch that it should stop
		// processing more content (otherwise it will run for all children).
		// It will be returned once a matching config is found.
		errFoundConfig := errors.New("success, found matching config")

		err := c8dimages.Dispatch(ctx, presentChildrenHandler(store, c8dimages.HandlerFunc(func(ctx context.Context, desc ocispec.Descriptor) (subdescs []ocispec.Descriptor, _ error) {
			if c8dimages.IsManifestType(desc.MediaType) {
				// BuildKit attestation manifests carry a config with no user
				// labels, which would cause negated label filters
				// (label!=key=value) to spuriously match. Skip the whole subtree.
				if _, has := desc.Annotations[attestation.DockerAnnotationReferenceType]; has {
					return nil, c8dimages.ErrSkipDesc
				}
			}
			if !c8dimages.IsConfigType(desc.MediaType) {
				return nil, nil
			}
			var cfg configLabels
			if err := readJSON(ctx, store, desc, &cfg); err != nil {
				if cerrdefs.IsNotFound(err) {
					return nil, nil
				}
				return nil, err
			}

			for _, check := range checks {
				value, exists := cfg.Config.Labels[check.key]

				if check.onlyExists {
					// label! given without value, check if doesn't exist
					if check.negate {
						// Label exists, config doesn't match
						if exists {
							return nil, nil
						}
					} else {
						// Label should exist
						if !exists {
							// Label doesn't exist, config doesn't match
							return nil, nil
						}
					}
					continue
				} else if !exists {
					// We are checking value and label doesn't exist.
					if check.negate {
						continue
					}
					return nil, nil
				}

				valueEquals := value == check.value
				if valueEquals == check.negate {
					return nil, nil
				}
			}

			// This config matches the filter so we need to shop this image, stop dispatch.
			return nil, errFoundConfig
		})), nil, image.Target)

		if errors.Is(err, errFoundConfig) {
			return true
		}
		if err != nil {
			log.G(ctx).WithFields(log.Fields{
				"error":  err,
				"image":  image.Name,
				"checks": checks,
			}).Error("failed to check image labels")
		}

		return false
	}, nil
}

func computeSharedSize(data sharedSizeData, layers map[digest.Digest]int, blobs map[digest.Digest]int, sizeFn func(d digest.Digest) (int64, error)) (int64, error) {
	var sharedSize int64
	for _, chainID := range data.chainIDs {
		if layers[chainID] == 1 {
			continue
		}
		size, err := sizeFn(chainID)
		if err != nil {
			// Several images might share the same layer and neither of them
			// might be unpacked (for example if it's a non-host platform).
			if cerrdefs.IsNotFound(err) {
				continue
			}
			return 0, err
		}
		sharedSize += size
	}

	seen := map[digest.Digest]struct{}{}
	for _, desc := range data.content {
		if blobs[desc.Digest] == 1 {
			continue
		}

		if _, ok := seen[desc.Digest]; ok {
			continue
		}

		seen[desc.Digest] = struct{}{}
		sharedSize += desc.Size
	}

	return sharedSize, nil
}

// readJSON reads content pointed by the descriptor and unmarshals it into a specified output.
func readJSON(ctx context.Context, store content.Provider, desc ocispec.Descriptor, out any) error {
	data, err := content.ReadBlob(ctx, store, desc)
	if err != nil {
		err = errors.Wrapf(err, "failed to read config content")
		if cerrdefs.IsNotFound(err) {
			return errdefs.NotFound(err)
		}
		return err
	}

	err = json.Unmarshal(data, out)
	if err != nil {
		err = errors.Wrapf(err, "could not deserialize image config")
		if cerrdefs.IsNotFound(err) {
			return errdefs.NotFound(err)
		}
		return err
	}

	return nil
}
