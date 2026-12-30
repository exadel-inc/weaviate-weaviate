//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package lsmkv

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv/segmentindex"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/diskio"
	"github.com/weaviate/weaviate/entities/lsmkv"
)

func TestSegment_StripTmpExtensions(t *testing.T) {
	logger, _ := test.NewNullLogger()
	existsOnLower := func(key []byte) (bool, error) { return false, nil }

	leftSegmentID := "1234567890"
	rightSegmentID := "2345678901"

	type createSegment func(t *testing.T, dir string) *segment
	createSegmentBloomCna := func(segmentFilename string) createSegment {
		bucketOptions := []BucketOption{
			WithStrategy(StrategyReplace),
			WithPread(true),
			WithUseBloomFilter(true),
			WithCalcCountNetAdditions(true),
			WithSegmentsChecksumValidationEnabled(false),
			WithSecondaryIndices(2),
		}
		expectedFileTypes := map[string]int{
			".bloom": 3,
			".cna":   1,
			".db":    1,
		}
		segmentConfig := segmentConfig{
			mmapContents:             false,
			useBloomFilter:           true,
			calcCountNetAdditions:    true,
			enableChecksumValidation: false,
		}

		return func(t *testing.T, dir string) *segment {
			createSegmentFilesUsingBucket(t, context.Background(), logger, dir, segmentFilename, bucketOptions, expectedFileTypes)

			segment, err := newSegment(filepath.Join(dir, segmentFilename), logger, nil, existsOnLower, segmentConfig)
			require.NoError(t, err)

			return segment
		}
	}
	createSegmentMetadata := func(segmentFilename string) createSegment {
		bucketOptions := []BucketOption{
			WithStrategy(StrategyReplace),
			WithPread(true),
			WithUseBloomFilter(true),
			WithCalcCountNetAdditions(true),
			WithSegmentsChecksumValidationEnabled(false),
			WithWriteMetadata(true),
			WithSecondaryIndices(2),
		}
		expectedFileTypes := map[string]int{
			".metadata": 1,
			".db":       1,
		}
		segmentConfig := segmentConfig{
			mmapContents:             false,
			useBloomFilter:           true,
			calcCountNetAdditions:    true,
			writeMetadata:            true,
			enableChecksumValidation: false,
		}

		return func(t *testing.T, dir string) *segment {
			createSegmentFilesUsingBucket(t, context.Background(), logger, dir, segmentFilename, bucketOptions, expectedFileTypes)

			segment, err := newSegment(filepath.Join(dir, segmentFilename), logger, nil, existsOnLower, segmentConfig)
			require.NoError(t, err)

			return segment
		}
	}

	assertFilenames := func(t *testing.T, dir string, expectedFilenames []string) {
		t.Helper()

		entries, err := os.ReadDir(dir)
		require.NoError(t, err)

		filenamesMap := make(map[string]struct{}, len(entries))
		for i := range entries {
			filenamesMap[entries[i].Name()] = struct{}{}
		}

		require.Len(t, filenamesMap, len(expectedFilenames))
		for i := range expectedFilenames {
			assert.Contains(t, filenamesMap, expectedFilenames[i])
		}
	}

	for _, tc := range []struct {
		name              string
		createSegment     createSegment
		expectedFilenames []string
	}{
		{
			name:          "bloom + cna, single id name (left)",
			createSegment: createSegmentBloomCna(fmt.Sprintf("segment-%s.db.tmp", leftSegmentID)),
			expectedFilenames: []string{
				fmt.Sprintf("segment-%s.db", leftSegmentID),
				fmt.Sprintf("segment-%s.cna", leftSegmentID),
				fmt.Sprintf("segment-%s.bloom", leftSegmentID),
				fmt.Sprintf("segment-%s.secondary.0.bloom", leftSegmentID),
				fmt.Sprintf("segment-%s.secondary.1.bloom", leftSegmentID),
			},
		},
		{
			name:          "bloom + cna, single id name (right)",
			createSegment: createSegmentBloomCna(fmt.Sprintf("segment-%s.db.tmp", rightSegmentID)),
			expectedFilenames: []string{
				fmt.Sprintf("segment-%s.db", rightSegmentID),
				fmt.Sprintf("segment-%s.cna", rightSegmentID),
				fmt.Sprintf("segment-%s.bloom", rightSegmentID),
				fmt.Sprintf("segment-%s.secondary.0.bloom", rightSegmentID),
				fmt.Sprintf("segment-%s.secondary.1.bloom", rightSegmentID),
			},
		},
		{
			name:          "bloom + cna, double id name (gets name from right)",
			createSegment: createSegmentBloomCna(fmt.Sprintf("segment-%s_%s.db.tmp", leftSegmentID, rightSegmentID)),
			expectedFilenames: []string{
				fmt.Sprintf("segment-%s.db", rightSegmentID),
				fmt.Sprintf("segment-%s.cna", rightSegmentID),
				fmt.Sprintf("segment-%s.bloom", rightSegmentID),
				fmt.Sprintf("segment-%s.secondary.0.bloom", rightSegmentID),
				fmt.Sprintf("segment-%s.secondary.1.bloom", rightSegmentID),
			},
		},
		{
			name:          "metadata, single id name (left)",
			createSegment: createSegmentMetadata(fmt.Sprintf("segment-%s.db.tmp", leftSegmentID)),
			expectedFilenames: []string{
				fmt.Sprintf("segment-%s.db", leftSegmentID),
				fmt.Sprintf("segment-%s.metadata", leftSegmentID),
			},
		},
		{
			name:          "metadata, single id name (right)",
			createSegment: createSegmentMetadata(fmt.Sprintf("segment-%s.db.tmp", rightSegmentID)),
			expectedFilenames: []string{
				fmt.Sprintf("segment-%s.db", rightSegmentID),
				fmt.Sprintf("segment-%s.metadata", rightSegmentID),
			},
		},
		{
			name:          "metadata, double id name (gets name from right)",
			createSegment: createSegmentMetadata(fmt.Sprintf("segment-%s_%s.db.tmp", leftSegmentID, rightSegmentID)),
			expectedFilenames: []string{
				fmt.Sprintf("segment-%s.db", rightSegmentID),
				fmt.Sprintf("segment-%s.metadata", rightSegmentID),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			segment := tc.createSegment(t, dir)

			err := segment.stripTmpExtensions(leftSegmentID, rightSegmentID)
			require.NoError(t, err)

			assertFilenames(t, dir, tc.expectedFilenames)
		})
	}
}

// TestSegment_ListedDerivedFileMissingOnDisk covers a derived file that the
// file list says exists while it is gone from disk: it is computed again
// instead of failing the segment load.
func TestSegment_ListedDerivedFileMissingOnDisk(t *testing.T) {
	ctx := context.Background()
	logger, _ := test.NewNullLogger()
	existsOnLower := func(key []byte) (bool, error) { return false, nil }

	tests := []struct {
		name          string
		writeMetadata bool
		missingSuffix string
	}{
		{name: "bloom filter", missingSuffix: ".bloom"},
		{name: "secondary bloom filter", missingSuffix: ".secondary.0.bloom"},
		{name: "cna", missingSuffix: ".cna"},
		{name: "metadata", writeMetadata: true, missingSuffix: ".metadata"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			expectedFileTypes := map[string]int{".db": 1, ".bloom": 3, ".cna": 1}
			if tt.writeMetadata {
				expectedFileTypes = map[string]int{".db": 1, ".metadata": 1}
			}
			createSegmentFilesUsingBucket(t, ctx, logger, dir, "segment-1234567890.db", []BucketOption{
				WithStrategy(StrategyReplace),
				WithUseBloomFilter(true),
				WithCalcCountNetAdditions(true),
				WithWriteMetadata(tt.writeMetadata),
				WithSecondaryIndices(2),
			}, expectedFileTypes)

			fileList := map[string]int64{}
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			for i := range entries {
				info, err := entries[i].Info()
				require.NoError(t, err)
				fileList[entries[i].Name()] = info.Size()
			}

			missingFile := "segment-1234567890" + tt.missingSuffix
			require.Contains(t, fileList, missingFile)
			require.NoError(t, os.Remove(filepath.Join(dir, missingFile)))

			seg, err := newSegment(filepath.Join(dir, "segment-1234567890.db"), logger, nil,
				existsOnLower, segmentConfig{
					useBloomFilter:        true,
					calcCountNetAdditions: true,
					writeMetadata:         tt.writeMetadata,
					fileList:              fileList,
				})
			require.NoError(t, err)
			defer seg.close()

			require.FileExists(t, filepath.Join(dir, missingFile))
		})
	}
}

func createSegmentFilesUsingBucket(t *testing.T, ctx context.Context, logger logrus.FieldLogger, path, segmentFilename string,
	bucketOptions []BucketOption, expectedFileTypes map[string]int,
) {
	t.Helper()

	func() {
		b, err := NewBucketCreator().NewBucket(ctx, path, "", logger, nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), bucketOptions...)
		require.NoError(t, err)
		defer b.Shutdown(ctx)

		err = b.Put([]byte("key"), []byte("value"), WithSecondaryKey(0, []byte("seckey0")), WithSecondaryKey(1, []byte("seckey1")))
		require.NoError(t, err)

		err = b.FlushMemtable()
		require.NoError(t, err)
	}()

	entries, err := os.ReadDir(path)
	require.NoError(t, err)

	var oldSegmentName string
	newSegmentName := "segment-" + segmentID(segmentFilename)

	fileTypes := map[string]int{}
	for i := range entries {
		fileTypes[filepath.Ext(entries[i].Name())] += 1
		if oldSegmentName == "" {
			oldSegmentName = "segment-" + segmentID(entries[i].Name())
		}
	}

	require.Len(t, fileTypes, len(expectedFileTypes))
	for ext, count := range expectedFileTypes {
		require.Contains(t, fileTypes, ext)
		require.Equal(t, count, fileTypes[ext])
	}

	tmpExt := ""
	if filepath.Ext(segmentFilename) == ".tmp" {
		tmpExt = ".tmp"
	}

	for i := range entries {
		oldFilename := entries[i].Name()
		newFilename := strings.ReplaceAll(oldFilename, oldSegmentName, newSegmentName) + tmpExt

		err = os.Rename(filepath.Join(path, oldFilename), filepath.Join(path, newFilename))
		require.NoError(t, err)
	}

	err = diskio.Fsync(path)
	require.NoError(t, err)
}

// A segment whose header does not fit its file must fail to open with
// ErrCorruptIndex, not by a slice panic that newSegment's recover turns into
// an anonymous error.
func TestSegment_HeaderPastEndOfFileFailsToOpen(t *testing.T) {
	logger, _ := test.NewNullLogger()

	header := func(h segmentindex.Header, tail ...uint64) []byte {
		var buf bytes.Buffer
		_, err := h.WriteTo(&buf)
		require.NoError(t, err)
		out := buf.Bytes()
		for _, v := range tail {
			out = binary.LittleEndian.AppendUint64(out, v)
		}
		return out
	}

	tests := []struct {
		name     string
		contents func() []byte
	}{
		{
			name:     "shorter than the header",
			contents: func() []byte { return []byte{0x00, 0x01} },
		},
		{
			name: "inverted header past the file",
			contents: func() []byte {
				return append(header(segmentindex.Header{
					Strategy:   segmentindex.StrategyInverted,
					IndexStart: segmentindex.HeaderSize + 2,
				}), 0x00, 0x00)
			},
		},
		{
			name: "secondary index offsets past the file",
			contents: func() []byte {
				return header(segmentindex.Header{
					Strategy:         segmentindex.StrategyReplace,
					SecondaryIndices: 2,
					IndexStart:       segmentindex.HeaderSize,
				}, segmentindex.HeaderSize+16)
			},
		},
		{
			name: "secondary index offset past the file",
			contents: func() []byte {
				return header(segmentindex.Header{
					Strategy:         segmentindex.StrategyReplace,
					SecondaryIndices: 1,
					IndexStart:       segmentindex.HeaderSize,
				}, 1000)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "segment-1234567890.db")
			require.NoError(t, os.WriteFile(path, tt.contents(), 0o644))

			_, err := newSegment(path, logger, nil, nil, segmentConfig{})
			require.Error(t, err)
			require.ErrorIs(t, err, lsmkv.ErrCorruptIndex)
			require.NotContains(t, err.Error(), "unexpected error loading segment")
		})
	}
}
